package io.mwone.plugins.redis;

import io.mwone.core.plugin.ApiErrors;
import java.util.ArrayList;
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
 * Index-port management API for Redis test-isolation operations (key listing and DB flushing).
 */
@RestController
@RequestMapping("/api/plugins/redis-8")
public class RedisAdminController {

    private final RedisPlugin plugin;

    public RedisAdminController(RedisPlugin plugin) {
        this.plugin = plugin;
    }

    @GetMapping("/keys")
    public ResponseEntity<?> keys(
            @RequestParam(value = "db", defaultValue = "0") int db,
            @RequestParam(value = "pattern", defaultValue = "*") String pattern) {
        RedisEngine engine = plugin.engine();
        if (engine == null) {
            return serviceUnavailable();
        }
        try {
            List<Map<String, Object>> result = new ArrayList<>();
            for (RedisEngine.KeyView key : engine.listKeys(db, pattern)) {
                Map<String, Object> view = new LinkedHashMap<>();
                view.put("key", key.key());
                view.put("keyBase64", key.keyBase64());
                view.put("db", key.db());
                view.put("type", key.type());
                view.put("ttlMs", key.ttlMs());
                result.add(view);
            }
            return ResponseEntity.ok(result);
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(ApiErrors.badRequest(e.getMessage()));
        }
    }

    @DeleteMapping("/db")
    public ResponseEntity<?> flush(@RequestParam(value = "db", required = false) Integer db) {
        RedisEngine engine = plugin.engine();
        if (engine == null) {
            return serviceUnavailable();
        }
        try {
            int removed = db == null ? engine.flushAll() : engine.flushDb(db);
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("db", db);
            body.put("all", db == null);
            body.put("flushed", removed);
            return ResponseEntity.ok(body);
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(ApiErrors.badRequest(e.getMessage()));
        }
    }

    private static ResponseEntity<Map<String, Object>> serviceUnavailable() {
        return ResponseEntity.status(503).body(
                ApiErrors.body("service_unavailable", "Redis plugin is not started"));
    }
}