package io.mwone.plugins.zookeeper;

import io.mwone.core.plugin.ApiErrors;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Index-port management API for ZooKeeper tree inspection and test-isolation subtree deletion.
 */
@RestController
@RequestMapping("/api/plugins/zookeeper-3")
public class ZookeeperAdminController {

    private final ZookeeperPlugin plugin;

    public ZookeeperAdminController(ZookeeperPlugin plugin) {
        this.plugin = plugin;
    }

    @GetMapping("/tree")
    public ResponseEntity<?> tree(@RequestParam(value = "path", defaultValue = "/") String path) {
        if (!ZkStore.validPath(path)) {
            return ResponseEntity.badRequest().body(ApiErrors.badRequest("invalid ZooKeeper path: " + path));
        }
        ZkStore store = plugin.store();
        if (store == null) {
            return serviceUnavailable();
        }
        ZkStore.TreeNode tree = store.tree(path);
        if (tree == null) {
            return ResponseEntity.status(404).body(ApiErrors.notFound("ZooKeeper node not found: " + path));
        }
        return ResponseEntity.ok(toView(tree));
    }

    @DeleteMapping("/tree")
    public ResponseEntity<?> deleteTree(@RequestParam(value = "path", defaultValue = "/") String path) {
        if (!ZkStore.validPath(path)) {
            return ResponseEntity.badRequest().body(ApiErrors.badRequest("invalid ZooKeeper path: " + path));
        }
        ZkStore store = plugin.store();
        if (store == null) {
            return serviceUnavailable();
        }
        ZkStore.DeleteResult result = store.deleteTree(path);
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("path", path);
        body.put("deleted", result.deleted());
        body.put("paths", result.paths());
        return ResponseEntity.ok(body);
    }

    private static Map<String, Object> toView(ZkStore.TreeNode node) {
        Map<String, Object> view = new LinkedHashMap<>();
        view.put("path", node.path());
        view.put("data", new String(node.data(), StandardCharsets.UTF_8));
        view.put("dataBase64", Base64.getEncoder().encodeToString(node.data()));
        view.put("size", node.size());
        view.put("version", node.version());
        view.put("cversion", node.cversion());
        view.put("aversion", node.aversion());
        view.put("ephemeral", node.ephemeralOwner() != 0);
        view.put("ephemeralOwner", node.ephemeralOwner());
        view.put("container", node.container());
        view.put("czxid", node.czxid());
        view.put("mzxid", node.mzxid());
        view.put("pzxid", node.pzxid());
        view.put("ctime", node.ctime());
        view.put("mtime", node.mtime());
        List<Map<String, Object>> children = new ArrayList<>();
        for (ZkStore.TreeNode child : node.children()) {
            children.add(toView(child));
        }
        view.put("children", children);
        return view;
    }

    private static ResponseEntity<Map<String, Object>> serviceUnavailable() {
        return ResponseEntity.status(503).body(
                ApiErrors.body("service_unavailable", "ZooKeeper plugin is not started"));
    }
}