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
                .response("200", "Instance array", List.of(instance),
                        ApiSchemas.array(ApiSchemas.ref("EurekaInstance")))
                .build();
        Map<String, Object> deleted = new LinkedHashMap<>();
        deleted.put("deleted", true);
        deleted.put("app", "MY-SERVICE");
        deleted.put("instanceId", "127.0.0.1:my-service:8088");
        Map<String, Object> deleteProps = new LinkedHashMap<>();
        deleteProps.put("deleted", ApiSchemas.bool("true when an instance was removed, false when it was absent"));
        deleteProps.put("app", ApiSchemas.string("upper-cased application name"));
        deleteProps.put("instanceId", ApiSchemas.string());
        ManagementApiView deleteApi = ManagementApiView.builder("deleteEurekaInstance", "DELETE",
                        "/api/plugins/eureka/instances/{app}/{instanceId}")
                .summary("Remove one Eureka instance for test isolation")
                .description("Equivalent to the protocol DELETE /eureka/apps/{app}/{instanceId} cancel: removes "
                        + "the instance and records a DELETED entry in the delta queue so delta-pulling clients "
                        + "drop it. Idempotent: returns 200 with deleted=false when the instance does not exist. "
                        + "A still-running client may re-register itself on a later renewal.")
                .acceptJson()
                .pathParam("app", "Application name (case-insensitive)", "MY-SERVICE")
                .pathParam("instanceId", "Instance id", "127.0.0.1:my-service:8088")
                .response("200", "Deletion result", deleted,
                        ApiSchemas.object(deleteProps, "deleted", "app", "instanceId"))
                .build();
        Map<String, Object> reset = new LinkedHashMap<>();
        reset.put("reset", true);
        reset.put("removed", 2);
        Map<String, Object> resetProps = new LinkedHashMap<>();
        resetProps.put("reset", ApiSchemas.bool());
        resetProps.put("removed", ApiSchemas.integer("number of removed instances"));
        ManagementApiView resetApi = ManagementApiView.builder("resetEurekaRegistry", "POST",
                        "/api/plugins/eureka/reset")
                .summary("Remove all Eureka instances for test isolation")
                .description("Removes every registered instance and records a DELETED entry for each in the "
                        + "delta queue (so delta-pulling clients drop them). The registry stays empty; clients "
                        + "that are still running may re-register on their next renewal.")
                .acceptJson()
                .response("200", "Reset result", reset, ApiSchemas.object(resetProps, "reset", "removed"))
                .build();
        return List.of(api, deleteApi, resetApi);
    }

    static List<CurlExampleView> examples() {
        return List.of(
                new CurlExampleView("List registered Eureka instances",
                        "curl -sS '{{indexUrl}}/api/plugins/eureka/instances'"),
                new CurlExampleView("Remove one instance for test isolation",
                        "curl -sS -X DELETE '{{indexUrl}}/api/plugins/eureka/instances/MY-SERVICE/"
                                + "127.0.0.1:my-service:8088'"),
                new CurlExampleView("Remove all instances for test isolation",
                        "curl -sS -X POST '{{indexUrl}}/api/plugins/eureka/reset'"));
    }

    static List<String> notes() {
        return List.of(
                "Delete/reset management APIs run on the index port (no authentication) and avoid having to "
                        + "call the Eureka data-plane port or stop the whole simulator. They record DELETED delta "
                        + "entries like the protocol cancel; a client that is still running can register itself "
                        + "again on its next renewal (stop the client when the test needs a permanently empty registry).",
                "The HTML page /pages/eureka/index.html is for humans; use these JSON APIs for automation.");
    }

    static Map<String, Map<String, Object>> schemas() {
        Map<String, Map<String, Object>> schemas = new LinkedHashMap<>();
        schemas.put("EurekaInstance", instanceSchema());
        return schemas;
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
