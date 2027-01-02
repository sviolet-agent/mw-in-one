package io.mwone.plugins.eureka;

import io.mwone.core.plugin.ApiErrors;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Management API for the Eureka instances table and test-isolation operations on the index server.
 */
@RestController
@RequestMapping("/api/plugins/eureka")
public class EurekaAdminController {

    private final EurekaRegistry registry;

    public EurekaAdminController(EurekaRegistry registry) {
        this.registry = registry;
    }

    @GetMapping("/instances")
    public List<Map<String, Object>> instances() {
        long now = System.currentTimeMillis();
        List<EurekaInstance> all = new ArrayList<>(registry.allInstances());
        all.sort(Comparator.comparing((EurekaInstance i) -> i.app).thenComparing(i -> i.instanceId));
        List<Map<String, Object>> result = new ArrayList<>();
        for (EurekaInstance i : all) {
            Map<String, Object> view = new LinkedHashMap<>();
            view.put("app", i.app);
            view.put("instanceId", i.instanceId);
            view.put("hostName", i.hostName);
            view.put("ipAddr", i.ipAddr);
            view.put("port", i.port);
            view.put("status", i.status);
            view.put("overriddenStatus", i.overriddenStatus);
            view.put("vipAddress", i.vipAddress);
            view.put("metadata", new LinkedHashMap<>(i.metadata));
            view.put("lastUpdatedTimestamp", i.lastUpdatedTimestamp);
            view.put("lastDirtyTimestamp", i.lastDirtyTimestamp);
            view.put("lastRenewalTimestamp", i.leaseInfo.lastRenewalTimestamp);
            view.put("registrationTimestamp", i.leaseInfo.registrationTimestamp);
            view.put("leaseAgeMs", Math.max(0L, now - i.lastRenewalAt));
            result.add(view);
        }
        return result;
    }

    @DeleteMapping("/instances/{app}/{instanceId}")
    public ResponseEntity<?> delete(@PathVariable String app, @PathVariable String instanceId) {
        if (app == null || app.isBlank() || instanceId == null || instanceId.isBlank()) {
            return ResponseEntity.badRequest().body(ApiErrors.badRequest("app and instanceId are required"));
        }
        String normalizedApp = app.trim().toUpperCase(Locale.ROOT);
        int code = registry.cancel(normalizedApp, instanceId);
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("deleted", code == 200);
        body.put("app", normalizedApp);
        body.put("instanceId", instanceId);
        return ResponseEntity.ok(body);
    }

    @PostMapping("/reset")
    public Map<String, Object> reset() {
        int removed = registry.resetAll();
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("reset", true);
        body.put("removed", removed);
        return body;
    }
}
