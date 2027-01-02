package io.mwone.plugins.eureka;

import io.mwone.core.plugin.ApiSchemas;
import io.mwone.core.plugin.CurlExampleView;
import io.mwone.core.plugin.ManagementApiView;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * AI/CLI management API documentation for the Eureka plugin (read-only instance listing).
 */
final class EurekaManagementDocs {

    private EurekaManagementDocs() {
    }

    static List<ManagementApiView> apis() {
        Map<String, Object> instance = new LinkedHashMap<>();
        instance.put("app", "MY-SERVICE");
        instance.put("instanceId", "127.0.0.1:my-service:8088");
        instance.put("hostName", "127.0.0.1");
        instance.put("ipAddr", "127.0.0.1");
        instance.put("port", 8088);
        instance.put("status", "UP");
        instance.put("overriddenStatus", "UNKNOWN");
        instance.put("vipAddress", "my-service");
        instance.put("metadata", new LinkedHashMap<>());
        instance.put("lastUpdatedTimestamp", 1767250000000L);
        instance.put("lastDirtyTimestamp", 1767250000000L);
        instance.put("lastRenewalTimestamp", 1767250030000L);
        instance.put("registrationTimestamp", 1767250000000L);
        instance.put("leaseAgeMs", 1200L);
        ManagementApiView api = ManagementApiView.builder("listEurekaInstances", "GET",
                        "/api/plugins/eureka/instances")
                .summary("List all registered Eureka instances")
                .description("Read-only JSON view of the Eureka registry used by the HTML instance table. "
                        + "Instances are sorted by app then instanceId; expired leases are evicted by the "
                        + "plugin's eviction task.")
                .acceptJson()
                .response("200", "Instance array", List.of(instance), ApiSchemas.array(instanceSchema()))
                .build();
        return List.of(api);
    }

    static List<CurlExampleView> examples() {
        return List.of(new CurlExampleView("List registered Eureka instances",
                "curl -sS '{{indexUrl}}/api/plugins/eureka/instances'"));
    }

    static List<String> notes() {
        return List.of("This index-port management API is read-only. To reset registry state, use the Eureka "
                + "protocol on the Eureka server port (for example DELETE /eureka/apps/{APP}/{instanceId}, or "
                + "shut down/restart the registering client). The HTML page /pages/eureka/index.html is for "
                + "humans; use this API for automation.");
    }

    private static Map<String, Object> instanceSchema() {
        Map<String, Object> props = new LinkedHashMap<>();
        props.put("app", ApiSchemas.string());
        props.put("instanceId", ApiSchemas.string());
        props.put("hostName", ApiSchemas.string());
        props.put("ipAddr", ApiSchemas.string());
        props.put("port", ApiSchemas.integer());
        props.put("status", ApiSchemas.string());
        props.put("overriddenStatus", ApiSchemas.string());
        props.put("vipAddress", ApiSchemas.string());
        props.put("metadata", ApiSchemas.object(new LinkedHashMap<>()));
        props.put("lastUpdatedTimestamp", ApiSchemas.integer("epoch millis"));
        props.put("lastDirtyTimestamp", ApiSchemas.integer("epoch millis"));
        props.put("lastRenewalTimestamp", ApiSchemas.integer("epoch millis"));
        props.put("registrationTimestamp", ApiSchemas.integer("epoch millis"));
        props.put("leaseAgeMs", ApiSchemas.integer("milliseconds since last renewal"));
        return ApiSchemas.object(props, "app", "instanceId", "hostName", "ipAddr", "port", "status",
                "overriddenStatus", "vipAddress", "metadata", "lastUpdatedTimestamp", "lastDirtyTimestamp",
                "lastRenewalTimestamp", "registrationTimestamp", "leaseAgeMs");
    }
}