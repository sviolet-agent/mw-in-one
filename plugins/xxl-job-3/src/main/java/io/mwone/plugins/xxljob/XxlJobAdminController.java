package io.mwone.plugins.xxljob;

import io.mwone.core.plugin.ApiErrors;
import jakarta.servlet.http.HttpServletRequest;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.util.UriUtils;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * Management API for the XXL-JOB page and automation scripts. Only reachable on the index
 * port: the core {@link io.mwone.core.web.PortAccessFilter} rejects these paths on the
 * admin data port.
 */
@RestController
@RequestMapping({"/api/plugins/xxl-job-3", "/api/xxl-job"})
public class XxlJobAdminController {

    private final XxlJobRegistry registry;
    private final XxlJobRecordStore store;
    private final XxlJobTriggerService triggerService;
    private final ObjectMapper mapper = new ObjectMapper();

    public XxlJobAdminController(XxlJobRegistry registry, XxlJobRecordStore store,
            XxlJobTriggerService triggerService) {
        this.registry = registry;
        this.store = store;
        this.triggerService = triggerService;
    }

    @PostMapping("/trigger")
    public ResponseEntity<?> trigger(@RequestBody(required = false) String body) {
        if (body == null || body.isBlank()) {
            return badRequest("request body must be a JSON object");
        }
        JsonNode root;
        try {
            root = mapper.readTree(body);
        } catch (Exception e) {
            return badRequest("invalid JSON body: " + e.getMessage());
        }
        if (root == null || !root.isObject()) {
            return badRequest("request body must be a JSON object");
        }
        String appName = textField(root, "appName");
        String jobHandler = textField(root, "jobHandler");
        if (jobHandler == null || jobHandler.isBlank()) {
            jobHandler = textField(root, "executorHandler");
        }
        String executorParams = textField(root, "executorParams");
        if (executorParams == null) {
            executorParams = "";
        }
        Long waitMs = longField(root, "waitMs");
        Integer jobId = intField(root, "jobId");
        String executorAddress = textField(root, "executorAddress");
        try {
            Map<String, Object> record = triggerService.trigger(appName, jobHandler, executorParams, waitMs, jobId,
                    executorAddress);
            return ResponseEntity.ok(record);
        } catch (IllegalArgumentException e) {
            return badRequest(e.getMessage());
        }
    }

    @GetMapping("/records")
    public ResponseEntity<?> records(
            @RequestParam(value = "limit", defaultValue = "50") int limit,
            @RequestParam(value = "status", required = false) String status) {
        String normalized;
        try {
            normalized = normalizeStatus(status);
        } catch (IllegalArgumentException e) {
            return badRequest(e.getMessage());
        }
        return ResponseEntity.ok(store.list(limit, normalized));
    }

    @DeleteMapping("/records")
    public ResponseEntity<?> deleteRecords(@RequestParam(value = "status", required = false) String status) {
        String normalized;
        try {
            normalized = normalizeStatus(status);
        } catch (IllegalArgumentException e) {
            return badRequest(e.getMessage());
        }
        int removed = store.clear(normalized);
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("deleted", removed);
        return ResponseEntity.ok(body);
    }

    @GetMapping("/records/{id}")
    public ResponseEntity<?> record(@PathVariable long id) {
        XxlJobRecord record = store.find(id);
        if (record == null) {
            return ResponseEntity.status(404).body(ApiErrors.notFound("Trigger record not found: " + id));
        }
        return ResponseEntity.ok(record.snapshot());
    }

    @GetMapping("/executors")
    public List<Map<String, Object>> executors(
            @RequestParam(value = "includeExpired", defaultValue = "false") boolean includeExpired) {
        long now = System.currentTimeMillis();
        List<Map<String, Object>> result = new ArrayList<>();
        for (XxlJobRegistry.ExecutorEntry entry : registry.executors(includeExpired)) {
            Map<String, Object> view = new LinkedHashMap<>();
            view.put("appName", entry.appName());
            view.put("address", entry.address());
            view.put("alive", registry.isAlive(entry));
            view.put("registeredAt", entry.registeredAt());
            view.put("lastRegistryTime", entry.lastRegistryTime());
            view.put("ageMs", Math.max(0L, now - entry.lastRegistryTime()));
            result.add(view);
        }
        return result;
    }

    @DeleteMapping({"/executors", "/executors/**"})
    public ResponseEntity<?> deleteExecutor(HttpServletRequest request,
            @RequestParam(value = "appName", required = false) String appName,
            @RequestParam(value = "address", required = false) String addressParam) {
        String address;
        if (addressParam != null && !addressParam.isBlank()) {
            address = addressParam.trim();
        } else {
            String path = request.getRequestURI();
            String marker = "/executors/";
            int index = path.indexOf(marker);
            if (index < 0) {
                return badRequest("executor address is required in the path or address query parameter");
            }
            String rawAddress = path.substring(index + marker.length());
            try {
                address = UriUtils.decode(rawAddress, StandardCharsets.UTF_8);
            } catch (IllegalArgumentException e) {
                return badRequest("invalid executor address encoding: " + e.getMessage());
            }
        }
        if (address.isBlank()) {
            return badRequest("executor address is required in the path or address query parameter");
        }
        String app = appName == null || appName.isBlank() ? null : appName.trim();
        String normalizedAddress = XxlJobRegistry.normalizeAddress(address);
        int removed = registry.removeByAddress(normalizedAddress, app);
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("deleted", removed);
        body.put("address", normalizedAddress);
        if (app != null) {
            body.put("appName", app);
        }
        return ResponseEntity.ok(body);
    }

    private static ResponseEntity<Map<String, Object>> badRequest(String message) {
        return ResponseEntity.badRequest().body(ApiErrors.badRequest(message));
    }

    private static String normalizeStatus(String status) {
        if (status == null || status.isBlank()) {
            return null;
        }
        String normalized = status.trim().toUpperCase(Locale.ROOT);
        if (!XxlJobRecord.STATUSES.contains(normalized)) {
            throw new IllegalArgumentException("Unknown status: " + status + "; allowed: "
                    + String.join(", ", XxlJobRecord.STATUSES));
        }
        return normalized;
    }

    private static String textField(JsonNode root, String field) {
        JsonNode node = root.get(field);
        if (node == null || node.isNull() || node.isMissingNode()) {
            return null;
        }
        return node.isTextual() ? node.asString() : node.toString();
    }

    private static Long longField(JsonNode root, String field) {
        JsonNode node = root.get(field);
        if (node == null || node.isNull() || node.isMissingNode()) {
            return null;
        }
        if (node.isNumber()) {
            return node.asLong();
        }
        if (node.isTextual()) {
            try {
                return Long.parseLong(node.asString().trim());
            } catch (NumberFormatException e) {
                return null;
            }
        }
        return null;
    }

    private static Integer intField(JsonNode root, String field) {
        JsonNode node = root.get(field);
        if (node == null || node.isNull() || node.isMissingNode()) {
            return null;
        }
        if (node.isNumber()) {
            return node.asInt();
        }
        if (node.isTextual()) {
            try {
                return Integer.parseInt(node.asString().trim());
            } catch (NumberFormatException e) {
                return null;
            }
        }
        return null;
    }
}
