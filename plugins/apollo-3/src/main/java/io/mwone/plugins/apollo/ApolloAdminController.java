package io.mwone.plugins.apollo;

import io.mwone.core.plugin.ApiErrors;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Management API for the Apollo editor page. Only reachable on the index port: the core
 * {@link io.mwone.core.web.PortAccessFilter} rejects management paths on Config/Admin ports.
 */
@RestController
@RequestMapping("/api/plugins/apollo-3")
public class ApolloAdminController {

    private final ApolloConfigStore store;

    public ApolloAdminController(ApolloConfigStore store) {
        this.store = store;
    }

    public record PublishRequest(String content, String format) {
    }

    @GetMapping("/configs")
    public List<Map<String, Object>> list() {
        List<Map<String, Object>> result = new ArrayList<>();
        for (ApolloConfigStore.StoredConfig config : store.list()) {
            result.add(summary(config));
        }
        return result;
    }

    @GetMapping("/configs/{appId}/{cluster}/{namespace}")
    public ResponseEntity<?> get(@PathVariable String appId, @PathVariable String cluster,
            @PathVariable String namespace) {
        ApolloConfigStore.StoredConfig config;
        try {
            config = store.findExact(appId, cluster, namespace);
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(ApiErrors.badRequest(e.getMessage()));
        }
        if (config == null) {
            return ResponseEntity.status(404).body(ApiErrors.notFound(
                    "配置不存在: " + appId + "/" + cluster + "/" + namespace));
        }
        return ResponseEntity.ok(detail(config));
    }

    @PutMapping("/configs/{appId}/{cluster}/{namespace}")
    public ResponseEntity<?> publish(@PathVariable String appId, @PathVariable String cluster,
            @PathVariable String namespace, @RequestBody(required = false) PublishRequest request) {
        try {
            ApolloConfigStore.StoredConfig stored = store.publish(appId, cluster, namespace,
                    request == null ? null : request.content(),
                    request == null ? null : ConfigFormat.parse(request.format()));
            return ResponseEntity.ok(detail(stored));
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(ApiErrors.badRequest(e.getMessage()));
        } catch (IllegalStateException e) {
            return ResponseEntity.internalServerError().body(ApiErrors.internalError(e.getMessage()));
        }
    }

    @PostMapping("/configs/{appId}/{cluster}/{namespace}/reset")
    public ResponseEntity<?> reset(@PathVariable String appId, @PathVariable String cluster,
            @PathVariable String namespace) {
        try {
            ApolloConfigStore.StoredConfig existing = store.findExact(appId, cluster, namespace);
            ApolloConfigStore.StoredConfig stored = store.publish(appId, cluster, namespace, "",
                    existing == null ? null : existing.format());
            return ResponseEntity.ok(detail(stored));
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(ApiErrors.badRequest(e.getMessage()));
        } catch (IllegalStateException e) {
            return ResponseEntity.internalServerError().body(ApiErrors.internalError(e.getMessage()));
        }
    }

    @DeleteMapping("/configs/{appId}/{cluster}/{namespace}")
    public ResponseEntity<?> delete(@PathVariable String appId, @PathVariable String cluster,
            @PathVariable String namespace) {
        try {
            ApolloConfigStore.StoredConfig removed = store.deleteExact(appId, cluster, namespace);
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("deleted", removed != null);
            body.put("appId", removed != null ? removed.appId() : appId);
            body.put("cluster", removed != null ? removed.cluster() : cluster);
            body.put("namespace", removed != null ? removed.namespace() : namespace);
            return ResponseEntity.ok(body);
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(ApiErrors.badRequest(e.getMessage()));
        } catch (IllegalStateException e) {
            return ResponseEntity.internalServerError().body(ApiErrors.internalError(e.getMessage()));
        }
    }

    @DeleteMapping("/configs")
    public ResponseEntity<?> deleteAll(@RequestParam(value = "appId", required = false) String appId,
            @RequestParam(value = "cluster", required = false) String cluster,
            @RequestParam(value = "namespace", required = false) String namespace) {
        if (appId == null || appId.isBlank()) {
            return ResponseEntity.badRequest().body(ApiErrors.badRequest("appId is required for batch delete"));
        }
        try {
            List<ApolloConfigStore.StoredConfig> removed = store.deleteMatching(appId, cluster, namespace);
            List<Map<String, Object>> configs = new ArrayList<>();
            for (ApolloConfigStore.StoredConfig config : removed) {
                Map<String, Object> entry = new LinkedHashMap<>();
                entry.put("appId", config.appId());
                entry.put("cluster", config.cluster());
                entry.put("namespace", config.namespace());
                configs.add(entry);
            }
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("deleted", removed.size());
            body.put("configs", configs);
            return ResponseEntity.ok(body);
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(ApiErrors.badRequest(e.getMessage()));
        } catch (IllegalStateException e) {
            return ResponseEntity.internalServerError().body(ApiErrors.internalError(e.getMessage()));
        }
    }

    private static Map<String, Object> summary(ApolloConfigStore.StoredConfig config) {
        Map<String, Object> view = new LinkedHashMap<>();
        view.put("appId", config.appId());
        view.put("cluster", config.cluster());
        view.put("namespace", config.namespace());
        view.put("format", config.format().name().toLowerCase());
        view.put("formatName", config.format().displayName());
        view.put("releaseKey", config.releaseKey());
        view.put("updatedAt", config.updatedAt());
        view.put("size", config.content().length());
        return view;
    }

    private static Map<String, Object> detail(ApolloConfigStore.StoredConfig config) {
        Map<String, Object> view = new LinkedHashMap<>();
        view.put("appId", config.appId());
        view.put("cluster", config.cluster());
        view.put("namespace", config.namespace());
        view.put("format", config.format().name().toLowerCase());
        view.put("formatName", config.format().displayName());
        view.put("content", config.content());
        view.put("releaseKey", config.releaseKey());
        view.put("updatedAt", config.updatedAt());
        view.put("size", config.content().length());
        return view;
    }
}
