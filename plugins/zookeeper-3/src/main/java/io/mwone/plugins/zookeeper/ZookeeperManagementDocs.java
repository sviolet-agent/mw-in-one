package io.mwone.plugins.zookeeper;

import io.mwone.core.plugin.ApiSchemas;
import io.mwone.core.plugin.CurlExampleView;
import io.mwone.core.plugin.ManagementApiView;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * AI/CLI management API documentation for the ZooKeeper plugin test-isolation endpoints.
 */
final class ZookeeperManagementDocs {

    private ZookeeperManagementDocs() {
    }

    static List<ManagementApiView> apis() {
        Map<String, Object> child = new LinkedHashMap<>();
        child.put("path", "/services/orders/inst-1");
        child.put("data", "10.0.0.1");
        child.put("dataBase64", "MTAuMC4wLjE=");
        child.put("size", 8);
        child.put("version", 0);
        child.put("cversion", 0);
        child.put("aversion", 0);
        child.put("ephemeral", true);
        child.put("ephemeralOwner", 123456789L);
        child.put("container", false);
        child.put("czxid", 1L);
        child.put("mzxid", 1L);
        child.put("pzxid", 1L);
        child.put("ctime", 1767250000000L);
        child.put("mtime", 1767250000000L);
        child.put("children", List.of());
        Map<String, Object> root = new LinkedHashMap<>();
        root.put("path", "/services");
        root.put("data", "");
        root.put("dataBase64", "");
        root.put("size", 0);
        root.put("version", 0);
        root.put("cversion", 1);
        root.put("aversion", 0);
        root.put("ephemeral", false);
        root.put("ephemeralOwner", 0L);
        root.put("container", false);
        root.put("czxid", 1L);
        root.put("mzxid", 1L);
        root.put("pzxid", 2L);
        root.put("ctime", 1767250000000L);
        root.put("mtime", 1767250000000L);
        root.put("children", List.of(child));
        ManagementApiView tree = ManagementApiView.builder("getZookeeperTree", "GET",
                        "/api/plugins/zookeeper-3/tree")
                .summary("Read a ZooKeeper subtree as nested JSON")
                .description("Returns the node at path (default /) and every descendant recursively, with path, "
                        + "UTF-8 data, Base64 data, stat fields, ephemeral owner and container marker. Children are "
                        + "sorted by name. Returns 404 when the path does not exist.")
                .acceptJson()
                .queryParam("path", false, "ZooKeeper node path to start from (default /)", "/services")
                .response("200", "Subtree rooted at path", root, ApiSchemas.ref("ZookeeperTree"))
                .response("400", "Invalid ZooKeeper path",
                        errorExample("bad_request", "invalid ZooKeeper path: services"))
                .response("404", "Node does not exist",
                        errorExample("not_found", "ZooKeeper node not found: /missing"))
                .build();
        Map<String, Object> deleted = new LinkedHashMap<>();
        deleted.put("path", "/services");
        deleted.put("deleted", 2);
        deleted.put("paths", List.of("/services/orders/inst-1", "/services/orders", "/services"));
        Map<String, Object> props = new LinkedHashMap<>();
        props.put("path", ApiSchemas.string("requested path"));
        props.put("deleted", ApiSchemas.integer("number of deleted nodes (0 when path did not exist)"));
        props.put("paths", ApiSchemas.array(ApiSchemas.string("deleted node path, children before parents")));
        ManagementApiView delete = ManagementApiView.builder("deleteZookeeperTree", "DELETE",
                        "/api/plugins/zookeeper-3/tree")
                .summary("Delete a ZooKeeper subtree (or all non-root nodes) for test isolation")
                .description("Deletes the node at path and all descendants in post-order and wakes matching "
                        + "watchers. Ephemeral nodes are removed from their owning sessions. path=/ removes every "
                        + "node except the root node / (the root itself is never deleted). Idempotent: returns "
                        + "deleted=0 and an empty paths array when the path does not exist.")
                .acceptJson()
                .queryParam("path", false, "Subtree root to delete; / clears all non-root nodes (default /)", "/services")
                .response("200", "Deleted node count and paths", deleted,
                        ApiSchemas.object(props, "path", "deleted", "paths"))
                .response("400", "Invalid ZooKeeper path",
                        errorExample("bad_request", "invalid ZooKeeper path: services"))
                .build();
        return List.of(tree, delete);
    }

    static Map<String, Map<String, Object>> schemas() {
        Map<String, Object> props = new LinkedHashMap<>();
        props.put("path", ApiSchemas.string());
        props.put("data", ApiSchemas.string("data decoded as UTF-8"));
        props.put("dataBase64", ApiSchemas.string("exact data bytes encoded as Base64"));
        props.put("size", ApiSchemas.integer("data length in bytes"));
        props.put("version", ApiSchemas.integer());
        props.put("cversion", ApiSchemas.integer());
        props.put("aversion", ApiSchemas.integer());
        props.put("ephemeral", ApiSchemas.bool());
        props.put("ephemeralOwner", ApiSchemas.integer("owning session id, 0 for persistent nodes"));
        props.put("container", ApiSchemas.bool("true when created as a container node"));
        props.put("czxid", ApiSchemas.integer());
        props.put("mzxid", ApiSchemas.integer());
        props.put("pzxid", ApiSchemas.integer());
        props.put("ctime", ApiSchemas.integer("creation time, epoch millis"));
        props.put("mtime", ApiSchemas.integer("last data change time, epoch millis"));
        props.put("children", ApiSchemas.array(ApiSchemas.ref("ZookeeperTree")));
        Map<String, Map<String, Object>> schemas = new LinkedHashMap<>();
        schemas.put("ZookeeperTree", ApiSchemas.object(props, "path", "data", "dataBase64", "size",
                "version", "cversion", "aversion", "ephemeral", "ephemeralOwner", "container",
                "czxid", "mzxid", "pzxid", "ctime", "mtime", "children"));
        return schemas;
    }

    static List<CurlExampleView> examples() {
        return List.of(
                new CurlExampleView("Inspect the subtree under /services",
                        "curl -sS '{{indexUrl}}/api/plugins/zookeeper-3/tree?path=/services'"),
                new CurlExampleView("Delete one subtree for test isolation (watchers are notified)",
                        "curl -sS -X DELETE '{{indexUrl}}/api/plugins/zookeeper-3/tree?path=/services'"),
                new CurlExampleView("Clear all non-root nodes for test isolation",
                        "curl -sS -X DELETE '{{indexUrl}}/api/plugins/zookeeper-3/tree?path=/'"));
    }

    static List<String> notes() {
        return List.of(
                "The ZooKeeper ensemble ports share one in-memory data tree, so these index-port endpoints operate "
                        + "on the same state seen by every connected client, regardless of which ensemble port they use.",
                "DELETING a subtree removes children before parents and fires the same watch events as protocol "
                        + "deletes (including child watches on the parent and persistent recursive NodeDeleted events). "
                        + "Ephemeral nodes are detached from their sessions; path=/ keeps the root node and removes "
                        + "all other nodes. Node data is exposed as UTF-8 plus Base64 for binary values.");
    }

    private static Map<String, Object> errorExample(String code, String message) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("code", code);
        body.put("message", message);
        return body;
    }
}