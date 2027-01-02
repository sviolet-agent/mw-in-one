package io.mwone.plugins.redis;

import io.mwone.core.plugin.ApiSchemas;
import io.mwone.core.plugin.CurlExampleView;
import io.mwone.core.plugin.ManagementApiView;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * AI/CLI management API documentation for the Redis plugin test-isolation endpoints.
 */
final class RedisManagementDocs {

    private RedisManagementDocs() {
    }

    static List<ManagementApiView> apis() {
        Map<String, Object> key = new LinkedHashMap<>();
        key.put("key", "session:1");
        key.put("keyBase64", "c2Vzc2lvbjox");
        key.put("db", 0);
        key.put("type", "string");
        key.put("ttlMs", -1);
        ManagementApiView list = ManagementApiView.builder("listRedisKeys", "GET",
                        "/api/plugins/redis-8/keys")
                .summary("List Redis keys matching a glob pattern in one logical database")
                .description("Returns matching keys of the shared in-memory dataset sorted by key, with type and "
                        + "remaining TTL. The pattern uses Redis glob syntax (*, ?, [...], backslash escape) and "
                        + "defaults to *. db defaults to 0; standalone/sentinel accept 0..15, cluster accepts only 0.")
                .acceptJson()
                .queryParam("db", false, "Logical database index (default 0; cluster mode only supports 0)", "0")
                .queryParam("pattern", false, "Redis glob pattern (default *)", "session:*")
                .response("200", "Matching keys", List.of(key),
                        ApiSchemas.array(ApiSchemas.ref("RedisKeyInfo")))
                .response("400", "Invalid db index for the current mode",
                        errorExample("bad_request", "db must be in 0..15: 16"))
                .build();
        Map<String, Object> flushed = new LinkedHashMap<>();
        flushed.put("db", 0);
        flushed.put("all", false);
        flushed.put("flushed", 3);
        Map<String, Object> props = new LinkedHashMap<>();
        props.put("db", ApiSchemas.nullable(ApiSchemas.integer("database index, null when all databases were flushed")));
        props.put("all", ApiSchemas.bool("true when every database was flushed"));
        props.put("flushed", ApiSchemas.integer("number of removed keys"));
        ManagementApiView flush = ManagementApiView.builder("flushRedisDb", "DELETE", "/api/plugins/redis-8/db")
                .summary("Flush one Redis database or all databases for test isolation")
                .description("With db, removes every key in that logical database; without db, removes every key "
                        + "from all databases of the shared engine (FLUSHALL semantics, including cluster mode). "
                        + "Returns the number of removed keys. WATCH versions are bumped so guarded transactions "
                        + "fail; pub/sub subscriptions are not affected.")
                .acceptJson()
                .queryParam("db", false, "Logical database index; omit to flush all databases", "0")
                .response("200", "Flush result", flushed, ApiSchemas.object(props, "db", "all", "flushed"))
                .response("400", "Invalid db index for the current mode",
                        errorExample("bad_request", "only db 0 is available in cluster mode"))
                .build();
        return List.of(list, flush);
    }

    static Map<String, Map<String, Object>> schemas() {
        Map<String, Object> props = new LinkedHashMap<>();
        props.put("key", ApiSchemas.string("key decoded as UTF-8 (binary keys may contain replacement characters)"));
        props.put("keyBase64", ApiSchemas.string("exact key bytes encoded as Base64"));
        props.put("db", ApiSchemas.integer("logical database index"));
        props.put("type", ApiSchemas.enumString(List.of("string", "hash", "list", "set", "zset")));
        props.put("ttlMs", ApiSchemas.integer("remaining TTL in milliseconds, or -1 when the key has no expiry"));
        Map<String, Map<String, Object>> schemas = new LinkedHashMap<>();
        schemas.put("RedisKeyInfo", ApiSchemas.object(props, "key", "keyBase64", "db", "type", "ttlMs"));
        return schemas;
    }

    static List<CurlExampleView> examples() {
        return List.of(
                new CurlExampleView("List keys matching session:* in db 0",
                        "curl -sS '{{indexUrl}}/api/plugins/redis-8/keys?db=0&pattern=session:*'"),
                new CurlExampleView("Flush db 0 before the next test",
                        "curl -sS -X DELETE '{{indexUrl}}/api/plugins/redis-8/db?db=0'"),
                new CurlExampleView("Flush every database of the shared Redis engine",
                        "curl -sS -X DELETE '{{indexUrl}}/api/plugins/redis-8/db'"));
    }

    static List<String> notes() {
        return List.of(
                "All Redis nodes and modes share one in-memory engine, so these index-port endpoints inspect or "
                        + "clear the same dataset regardless of the active mode. Standalone/sentinel support db 0..15; "
                        + "cluster mode keeps data only in db 0 and rejects other db values.",
                "GET /keys returns key decoded as UTF-8 plus keyBase64 with the exact bytes; pattern matching uses "
                        + "Redis glob semantics against the stored key bytes. Expired keys are filtered out. "
                        + "DELETE /db without db flushes all databases (FLUSHALL semantics even in cluster mode) and "
                        + "returns the removed key count; it does not drop pub/sub subscriptions or blocking waiters.");
    }

    private static Map<String, Object> errorExample(String code, String message) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("code", code);
        body.put("message", message);
        return body;
    }
}