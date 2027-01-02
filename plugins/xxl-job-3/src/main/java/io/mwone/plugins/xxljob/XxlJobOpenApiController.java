package io.mwone.plugins.xxljob;

import io.mwone.core.config.SimProperties;
import io.mwone.core.plugin.ApiErrors;
import jakarta.servlet.http.HttpServletRequest;
import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * XXL-JOB 3.4.2 admin open API used by executors: registry heartbeat, registry removal
 * and execution callbacks.
 *
 * <p>Served only on the plugin's admin data port. All protocol-level failures use HTTP 200
 * with an xxl-tool {@code Response} JSON ({@code {"code":500,"msg":"..."}}), matching the
 * official admin {@code OpenApiController}. Success is {@code {"code":200,"msg":"Success"}}.
 */
@RestController
public class XxlJobOpenApiController {

    private static final String ACCESS_TOKEN_HEADER = "XXL-JOB-ACCESS-TOKEN";
    private static final Logger log = LoggerFactory.getLogger(XxlJobOpenApiController.class);

    private final XxlJobRegistry registry;
    private final XxlJobRecordStore store;
    private final XxlJobProperties properties;
    private final SimProperties simProperties;
    private final ObjectMapper mapper = new ObjectMapper();

    public XxlJobOpenApiController(XxlJobRegistry registry, XxlJobRecordStore store,
            XxlJobProperties properties, SimProperties simProperties) {
        this.registry = registry;
        this.store = store;
        this.properties = properties;
        this.simProperties = simProperties;
    }

    @PostMapping("/api/registry")
    public ResponseEntity<Map<String, Object>> registry(
            HttpServletRequest request,
            @RequestHeader(value = ACCESS_TOKEN_HEADER, required = false) String token,
            @RequestBody(required = false) String body) {
        if (!onAdminPort(request)) {
            return wrongPort(request);
        }
        if (body == null || body.isBlank()) {
            return ResponseEntity.ok(fail("invalid request, requestBody empty."));
        }
        if (!tokenValid(token)) {
            return ResponseEntity.ok(fail("The access token is wrong."));
        }
        RegistryBody registryBody = parseRegistry(body);
        if (registryBody == null) {
            return ResponseEntity.ok(fail("openapi invoke error: invalid request body"));
        }
        if (!validRegistry(registryBody)) {
            return ResponseEntity.ok(fail("Illegal Argument."));
        }
        if (XxlJobRegistry.isLoopbackAddress(registryBody.registryValue())
                && !registry.contains(registryBody.registryKey(), registryBody.registryValue())) {
            log.warn("XXL-JOB 执行器注册地址使用回环地址: appName={}, address={}; 仅与调度中心同机可达。"
                            + "跨机部署请让执行器设置 xxl.job.executor.ip 为本机对调度中心可达的 IP，或直接设置 "
                            + "xxl.job.executor.address=http://<可达IP>:<端口>/",
                    registryBody.registryKey(), registryBody.registryValue());
        }
        registry.register(registryBody.registryKey(), registryBody.registryValue());
        return ResponseEntity.ok(success());
    }

    @PostMapping("/api/registryRemove")
    public ResponseEntity<Map<String, Object>> registryRemove(
            HttpServletRequest request,
            @RequestHeader(value = ACCESS_TOKEN_HEADER, required = false) String token,
            @RequestBody(required = false) String body) {
        if (!onAdminPort(request)) {
            return wrongPort(request);
        }
        if (body == null || body.isBlank()) {
            return ResponseEntity.ok(fail("invalid request, requestBody empty."));
        }
        if (!tokenValid(token)) {
            return ResponseEntity.ok(fail("The access token is wrong."));
        }
        RegistryBody registryBody = parseRegistry(body);
        if (registryBody == null) {
            return ResponseEntity.ok(fail("openapi invoke error: invalid request body"));
        }
        if (!validRegistry(registryBody)) {
            return ResponseEntity.ok(fail("Illegal Argument."));
        }
        registry.remove(registryBody.registryKey(), registryBody.registryValue());
        return ResponseEntity.ok(success());
    }

    @PostMapping("/api/callback")
    public ResponseEntity<Map<String, Object>> callback(
            HttpServletRequest request,
            @RequestHeader(value = ACCESS_TOKEN_HEADER, required = false) String token,
            @RequestBody(required = false) String body) {
        if (!onAdminPort(request)) {
            return wrongPort(request);
        }
        if (body == null || body.isBlank()) {
            return ResponseEntity.ok(fail("invalid request, requestBody empty."));
        }
        if (!tokenValid(token)) {
            return ResponseEntity.ok(fail("The access token is wrong."));
        }
        JsonNode root;
        try {
            root = mapper.readTree(body);
        } catch (Exception e) {
            return ResponseEntity.ok(fail("openapi invoke error: " + e.getMessage()));
        }
        if (root == null || !root.isArray()) {
            return ResponseEntity.ok(fail("openapi invoke error: requestBody must be a JSON array"));
        }
        for (JsonNode item : root) {
            if (item == null || !item.isObject()) {
                continue;
            }
            long logId = longField(item, "logId", 0L);
            int handleCode = intField(item, "handleCode", 0);
            String handleMsg = textField(item, "handleMsg");
            store.applyCallback(logId, handleCode, handleMsg);
        }
        return ResponseEntity.ok(success());
    }

    private boolean tokenValid(String token) {
        String configured = properties.getAccessToken();
        return configured == null || configured.isBlank() || configured.equals(token);
    }

    private boolean onAdminPort(HttpServletRequest request) {
        int adminPort = properties.getPort() + simProperties.getPortOffset();
        return request.getLocalPort() == adminPort;
    }

    private ResponseEntity<Map<String, Object>> wrongPort(HttpServletRequest request) {
        return ResponseEntity.status(404).body(ApiErrors.notFound("Port " + request.getLocalPort()
                + " does not serve xxl-job-3 data-plane APIs. Use the admin port "
                + (properties.getPort() + simProperties.getPortOffset()) + "."));
    }

    private RegistryBody parseRegistry(String body) {
        try {
            JsonNode root = mapper.readTree(body);
            if (root == null || !root.isObject()) {
                return null;
            }
            return new RegistryBody(
                    textField(root, "registryGroup"),
                    textField(root, "registryKey"),
                    textField(root, "registryValue"));
        } catch (Exception e) {
            return null;
        }
    }

    private static boolean validRegistry(RegistryBody body) {
        return body != null
                && !isBlank(body.registryGroup())
                && !isBlank(body.registryKey())
                && !isBlank(body.registryValue())
                && XxlJobRegistry.GROUP_EXECUTOR.equals(body.registryGroup());
    }

    private static Map<String, Object> success() {
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("code", 200);
        response.put("msg", "Success");
        return response;
    }

    private static Map<String, Object> fail(String msg) {
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("code", 500);
        response.put("msg", msg == null ? "Fail" : msg);
        return response;
    }

    private static String textField(JsonNode root, String field) {
        JsonNode node = root.get(field);
        if (node == null || node.isNull() || node.isMissingNode()) {
            return null;
        }
        return node.isTextual() ? node.asString() : node.toString();
    }

    private static long longField(JsonNode root, String field, long defaultValue) {
        JsonNode node = root.get(field);
        if (node == null || node.isNull() || node.isMissingNode()) {
            return defaultValue;
        }
        if (node.isNumber()) {
            return node.asLong();
        }
        if (node.isTextual()) {
            try {
                return Long.parseLong(node.asString().trim());
            } catch (NumberFormatException e) {
                return defaultValue;
            }
        }
        return defaultValue;
    }

    private static int intField(JsonNode root, String field, int defaultValue) {
        JsonNode node = root.get(field);
        if (node == null || node.isNull() || node.isMissingNode()) {
            return defaultValue;
        }
        if (node.isNumber()) {
            return node.asInt();
        }
        if (node.isTextual()) {
            try {
                return Integer.parseInt(node.asString().trim());
            } catch (NumberFormatException e) {
                return defaultValue;
            }
        }
        return defaultValue;
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }

    private record RegistryBody(String registryGroup, String registryKey, String registryValue) {
    }
}
