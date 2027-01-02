package io.mwone.plugins.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.env.Environment;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import redis.clients.jedis.Jedis;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * Index-port Redis test-isolation management API regression (keys listing, db flush, docs/OpenAPI).
 */
@SpringBootTest(classes = RedisTestApplication.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class RedisManagementApiTest {

    private static final int PORT;

    static {
        PORT = TestPorts.allocate(1)[0];
    }

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("server.port", () -> "0");
        registry.add("sim.plugins.redis-8.mode", () -> "standalone");
        registry.add("sim.plugins.redis-8.port", () -> String.valueOf(PORT));
    }

    @Autowired
    private Environment environment;

    private int indexPort;
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private final ObjectMapper mapper = new ObjectMapper();

    @BeforeEach
    void setUp() {
        indexPort = Integer.parseInt(environment.getProperty("local.server.port"));
    }

    @Test
    void listsKeysFlushesDbsAndValidatesDbErrors() throws Exception {
        try (Jedis jedis = new Jedis("127.0.0.1", PORT)) {
            jedis.select(0);
            jedis.set("session:1", "a");
            jedis.set("session:2", "b");
            jedis.pexpire("session:2", 60_000L);
            jedis.hset("hash:1", "field", "value");
            jedis.select(1);
            jedis.set("session:3", "c");
            jedis.select(2);
            jedis.set("other:1", "d");
        }

        HttpResponse<String> keys = get("/api/plugins/redis-8/keys?db=0&pattern=session:*");
        assertEquals(200, keys.statusCode(), keys.body());
        JsonNode keyList = mapper.readTree(keys.body());
        assertEquals(2, keyList.size());
        assertEquals("session:1", keyList.get(0).get("key").asString());
        assertEquals(Base64.getEncoder().encodeToString("session:1".getBytes(StandardCharsets.UTF_8)),
                keyList.get(0).get("keyBase64").asString());
        assertEquals(0, keyList.get(0).get("db").asInt());
        assertEquals("string", keyList.get(0).get("type").asString());
        assertEquals(-1L, keyList.get(0).get("ttlMs").asLong());
        assertEquals("session:2", keyList.get(1).get("key").asString());
        assertTrue(keyList.get(1).get("ttlMs").asLong() > 0L);

        JsonNode hashKeys = mapper.readTree(
                get("/api/plugins/redis-8/keys?db=0&pattern=hash:*").body());
        assertEquals(1, hashKeys.size());
        assertEquals("hash", hashKeys.get(0).get("type").asString());

        assertEquals(200, get("/api/plugins/redis-8/keys?db=1&pattern=*").statusCode());
        assertTrue(mapper.readTree(get("/api/plugins/redis-8/keys?db=1&pattern=*").body()).size() == 1);

        // Invalid db returns the standard error shape
        HttpResponse<String> badDb = get("/api/plugins/redis-8/keys?db=16&pattern=*");
        assertEquals(400, badDb.statusCode(), badDb.body());
        JsonNode badBody = mapper.readTree(badDb.body());
        assertEquals("bad_request", badBody.get("code").asString());
        assertTrue(badBody.get("message").asString().contains("db"));

        // Flush one db: only db 1 is removed
        HttpResponse<String> flushDb = delete("/api/plugins/redis-8/db?db=1");
        assertEquals(200, flushDb.statusCode(), flushDb.body());
        JsonNode flushBody = mapper.readTree(flushDb.body());
        assertEquals(1, flushBody.get("flushed").asInt());
        assertEquals(1, flushBody.get("db").asInt());
        assertEquals(false, flushBody.get("all").asBoolean());
        assertEquals(0, mapper.readTree(get("/api/plugins/redis-8/keys?db=1&pattern=*").body()).size());
        assertEquals(3, mapper.readTree(get("/api/plugins/redis-8/keys?db=0&pattern=*").body()).size());
        assertEquals(1, mapper.readTree(get("/api/plugins/redis-8/keys?db=2&pattern=*").body()).size());

        HttpResponse<String> badFlush = delete("/api/plugins/redis-8/db?db=16");
        assertEquals(400, badFlush.statusCode(), badFlush.body());
        assertEquals("bad_request", mapper.readTree(badFlush.body()).get("code").asString());

        // Flush all dbs: db omitted, all=true, db=null
        HttpResponse<String> flushAll = delete("/api/plugins/redis-8/db");
        assertEquals(200, flushAll.statusCode(), flushAll.body());
        JsonNode flushAllBody = mapper.readTree(flushAll.body());
        assertTrue(flushAllBody.get("all").asBoolean());
        assertTrue(flushAllBody.get("db").isNull());
        assertTrue(flushAllBody.get("flushed").asInt() >= 4);
        assertEquals(0, mapper.readTree(get("/api/plugins/redis-8/keys?db=0&pattern=*").body()).size());
        assertEquals(0, mapper.readTree(get("/api/plugins/redis-8/keys?db=2&pattern=*").body()).size());

        JsonNode openapi = mapper.readTree(get("/api/openapi.json").body());
        JsonNode schemas = openapi.get("components").get("schemas");
        assertNotNull(schemas.get("ErrorResponse"));
        assertNotNull(schemas.get("RedisKeyInfo"));
        JsonNode keysOp = openapi.get("paths").get("/api/plugins/redis-8/keys").get("get");
        assertEquals("#/components/schemas/RedisKeyInfo",
                keysOp.get("responses").get("200").get("content").get("application/json")
                        .get("schema").get("items").get("$ref").asString());
        assertEquals("#/components/schemas/ErrorResponse",
                keysOp.get("responses").get("400").get("content").get("application/json")
                        .get("schema").get("$ref").asString());
        JsonNode flushOp = openapi.get("paths").get("/api/plugins/redis-8/db").get("delete");
        assertEquals("#/components/schemas/ErrorResponse",
                flushOp.get("responses").get("400").get("content").get("application/json")
                        .get("schema").get("$ref").asString());
        JsonNode manifest = mapper.readTree(get("/api/manifest").body());
        boolean keysApi = false;
        boolean dbApi = false;
        for (JsonNode api : manifest.get("managementApis")) {
            if (!"redis-8".equals(api.get("pluginId").asString())) {
                continue;
            }
            if ("GET".equals(api.get("method").asString())
                    && "/api/plugins/redis-8/keys".equals(api.get("path").asString())) {
                keysApi = true;
            }
            if ("DELETE".equals(api.get("method").asString())
                    && "/api/plugins/redis-8/db".equals(api.get("path").asString())) {
                dbApi = true;
            }
        }
        assertTrue(keysApi && dbApi, manifest.get("managementApis").toString());
        String llms = get("/llms.txt").body();
        assertTrue(llms.contains("DELETE /api/plugins/redis-8/db"));
        assertTrue(llms.contains("GET /api/plugins/redis-8/keys"));
    }

    private HttpResponse<String> get(String path) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + indexPort + path))
                .timeout(Duration.ofSeconds(5)).GET().build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> delete(String path) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + indexPort + path))
                .timeout(Duration.ofSeconds(5)).DELETE().build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }
}