package io.mwone.plugins.apollo;

import io.mwone.core.config.SimProperties;
import io.mwone.core.plugin.PluginRegistry;
import io.mwone.core.plugin.ResolvedNode;
import io.mwone.core.web.AddressResolver;
import jakarta.servlet.http.HttpServletRequest;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Apollo Meta Service endpoints, reachable on both Config Service and Admin Service ports.
 * They return every configured port (built from the visitor-facing host), so a client pointed
 * at any single port discovers all of them.
 */
@RestController
public class ApolloServiceController {

    private static final String PLUGIN_ID = "apollo-3";

    private final PluginRegistry registry;
    private final SimProperties simProperties;

    public ApolloServiceController(PluginRegistry registry, SimProperties simProperties) {
        this.registry = registry;
        this.simProperties = simProperties;
    }

    @GetMapping("/services/config")
    public List<Map<String, Object>> configServices(HttpServletRequest request) {
        return serviceList(request, "config-service", "apollo-configservice");
    }

    @GetMapping("/services/admin")
    public List<Map<String, Object>> adminServices(HttpServletRequest request) {
        return serviceList(request, "admin-service", "apollo-adminservice");
    }

    /**
     * Deprecated in Apollo; kept for old clients that still probe it.
     */
    @GetMapping("/services/meta")
    public List<Map<String, Object>> metaServices() {
        return List.of();
    }

    private List<Map<String, Object>> serviceList(HttpServletRequest request, String role, String appName) {
        String host = AddressResolver.resolveHost(request, simProperties);
        List<Map<String, Object>> result = new ArrayList<>();
        for (ResolvedNode node : registry.runtime(PLUGIN_ID).nodes()) {
            if (!role.equals(node.role())) {
                continue;
            }
            String hostPort = host + ":" + node.port();
            Map<String, Object> service = new LinkedHashMap<>();
            service.put("appName", appName);
            service.put("instanceId", hostPort);
            service.put("homepageUrl", "http://" + hostPort + "/");
            result.add(service);
        }
        return result;
    }
}