package io.mwone.plugins.apollo;

import java.util.LinkedHashMap;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Config Service data-plane endpoint used by Apollo clients.
 *
 * <p>{@code GET /configs/{appId}/{cluster}/{namespace}?releaseKey=...}. Returns 304 when the
 * client already has the latest release, 404 when the namespace has never been published.
 * Properties namespaces are returned as a key/value map; file namespaces (yaml/yml/json/txt/xml)
 * are returned as {@code configurations.content}.
 */
@RestController
public class ApolloConfigController {

    private static final Logger LOG = LoggerFactory.getLogger(ApolloConfigController.class);
    private static final MediaType JSON_UTF8 = MediaType.parseMediaType("application/json;charset=UTF-8");

    private final ApolloConfigStore store;

    public ApolloConfigController(ApolloConfigStore store) {
        this.store = store;
    }

    @GetMapping("/configs/{appId}/{clusterName}/{namespace}")
    public ResponseEntity<?> queryConfig(
            @PathVariable String appId,
            @PathVariable String clusterName,
            @PathVariable String namespace,
            @RequestParam(value = "releaseKey", defaultValue = "-1") String clientReleaseKey,
            @RequestParam(value = "dataCenter", required = false) String dataCenter,
            @RequestParam(value = "ip", required = false) String clientIp,
            @RequestParam(value = "label", required = false) String label) {
        ApolloConfigStore.StoredConfig stored;
        try {
            stored = store.findForClient(appId, clusterName, namespace);
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().contentType(JSON_UTF8).body(Map.of("error", e.getMessage()));
        }
        if (stored == null) {
            LOG.warn("Apollo 配置未找到: appId={}, cluster={}, namespace={}; 当前已发布={}. "
                            + "请确认客户端 apollo.meta 指向本模拟器，且 app.id/cluster/namespace 与已发布配置一致",
                    appId, clusterName, namespace,
                    store.list().stream().map(c -> c.appId() + "/" + c.cluster() + "/" + c.namespace()).toList());
            Map<String, Object> error = new LinkedHashMap<>();
            error.put("error", "namespace 尚未发布");
            error.put("appId", appId);
            error.put("cluster", clusterName);
            error.put("namespace", namespace);
            return ResponseEntity.status(404).contentType(JSON_UTF8).body(error);
        }
        if (stored.releaseKey().equals(clientReleaseKey)) {
            return ResponseEntity.status(304).build();
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("appId", appId);
        body.put("cluster", stored.cluster());
        body.put("namespaceName", namespace);
        if (stored.format().isProperties()) {
            body.put("configurations", ApolloConfigStore.parseProperties(stored.content()));
        } else {
            Map<String, String> configurations = new LinkedHashMap<>();
            configurations.put("content", stored.content());
            body.put("configurations", configurations);
        }
        body.put("releaseKey", stored.releaseKey());
        return ResponseEntity.ok().contentType(JSON_UTF8).body(body);
    }
}
