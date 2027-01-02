package io.mwone.plugins.eureka;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.env.Environment;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * HTTP-level Eureka protocol regression: JSON/XML full + delta payloads, registration,
 * renewal, status override, metadata, cancel, lease expiry and port isolation.
 */
@SpringBootTest(classes = EurekaTestApplication.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class EurekaSimulatorTest {

    private static final int SERVER_PORT_1;
    private static final int SERVER_PORT_2;
    private static final int LEASE_SECONDS = 2;

    static {
        int[] ports = TestPorts.allocate(2);
        SERVER_PORT_1 = ports[0];
        SERVER_PORT_2 = ports[1];
    }

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("server.port", () -> "0");
        registry.add("sim.plugins.eureka.ports", () -> SERVER_PORT_1 + "," + SERVER_PORT_2);
        registry.add("sim.plugins.eureka.lease-expiration-duration-seconds", () -> String.valueOf(LEASE_SECONDS));
        registry.add("sim.plugins.eureka.eviction-interval-ms", () -> "100");
        registry.add("sim.plugins.eureka.delta-retention-ms", () -> "6000");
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
    void supportsJsonAndXmlRegistrationQueriesRenewalStatusMetadataAndCancel() throws Exception {
        String json = instanceJson("demo-1", "DEMO-APP", "localhost", "127.0.0.1", 8080, "UP");
        assertEquals(204, post(SERVER_PORT_1, "/eureka/apps/DEMO-APP", "application/json", json).statusCode());

        // Full registry, JSON: wrapped root, escaped delta/hash keys and expected instance fields
        HttpResponse<String> fullResponse = get(SERVER_PORT_1, "/eureka/apps/", "application/json");
        assertEquals(200, fullResponse.statusCode());
        JsonNode root = mapper.readTree(fullResponse.body());
        JsonNode applications = root.get("applications");
        assertNotNull(applications, "JSON must be wrapped in {\"applications\": ...}");
        assertTrue(applications.has("versions__delta"));
        assertTrue(applications.has("apps__hashcode"));
        JsonNode demoInstance = findInstance(applications, "DEMO-APP", "demo-1");
        assertNotNull(demoInstance);
        assertEquals("UP", demoInstance.get("status").asString());
        assertEquals(8080, demoInstance.get("port").get("$").asInt());
        assertEquals("true", demoInstance.get("port").get("@enabled").asString());
        assertEquals("MyOwn", demoInstance.get("dataCenterInfo").get("name").asString());
        assertEquals("z1", demoInstance.get("metadata").get("zone").asString());
        assertTrue(demoInstance.get("leaseInfo").has("lastRenewalTimestamp"));
        String dirtyTimestamp = demoInstance.get("lastDirtyTimestamp").asString();

        // Shared registry across both ports
        JsonNode secondPort = mapper.readTree(get(SERVER_PORT_2, "/eureka/apps/", "application/json").body());
        assertNotNull(findInstance(secondPort.get("applications"), "DEMO-APP", "demo-1"));

        // Single application and single instance queries (JSON root wrappers)
        JsonNode appNode = mapper.readTree(get(SERVER_PORT_1, "/eureka/apps/DEMO-APP", "application/json").body());
        assertEquals("DEMO-APP", appNode.get("application").get("name").asString());
        assertEquals(1, appNode.get("application").get("instance").size());
        JsonNode instanceNode = mapper.readTree(get(SERVER_PORT_1, "/eureka/apps/DEMO-APP/demo-1", "application/json").body());
        assertEquals("demo-1", instanceNode.get("instance").get("instanceId").asString());
        JsonNode byGlobalId = mapper.readTree(get(SERVER_PORT_2, "/eureka/instances/demo-1", "application/json").body());
        assertEquals("DEMO-APP", byGlobalId.get("instance").get("app").asString());
        assertEquals(404, get(SERVER_PORT_1, "/eureka/apps/DEMO-APP/missing", "application/json").statusCode());

        // VIP query
        JsonNode vip = mapper.readTree(get(SERVER_PORT_1, "/eureka/vips/DEMO-APP", "application/json").body());
        assertNotNull(findInstance(vip.get("applications"), "DEMO-APP", "demo-1"));

        // Full registry as XML (XStream layout, single-underscore keys)
        HttpResponse<String> xmlResponse = get(SERVER_PORT_1, "/eureka/apps/", "application/xml");
        assertEquals(200, xmlResponse.statusCode());
        String xml = xmlResponse.body();
        assertTrue(xml.contains("<applications>"), xml);
        assertTrue(xml.contains("<versions_delta>"), xml);
        assertTrue(xml.contains("<apps_hashcode>"), xml);
        assertTrue(xml.contains("<application><name>DEMO-APP</name>"), xml);
        assertTrue(xml.contains("<port enabled=\"true\">8080</port>"), xml);
        assertTrue(xml.contains("<overriddenstatus>UNKNOWN</overriddenstatus>"), xml);

        // XML registration body
        String xmlBody = "<instance><instanceId>xml-1</instanceId><hostName>xml-host</hostName><app>XML-APP</app>"
                + "<ipAddr>10.0.0.5</ipAddr><status>UP</status><overriddenstatus>UNKNOWN</overriddenstatus>"
                + "<port enabled=\"true\">9099</port><securePort enabled=\"false\">443</securePort>"
                + "<countryId>1</countryId>"
                + "<dataCenterInfo class=\"com.netflix.appinfo.InstanceInfo$DefaultDataCenterInfo\"><name>MyOwn</name></dataCenterInfo>"
                + "<leaseInfo><renewalIntervalInSecs>10</renewalIntervalInSecs><durationInSecs>30</durationInSecs></leaseInfo>"
                + "<metadata><region>north</region></metadata>"
                + "<vipAddress>XML-APP</vipAddress></instance>";
        assertEquals(204, post(SERVER_PORT_2, "/eureka/apps/XML-APP", "application/xml", xmlBody).statusCode());
        JsonNode xmlApp = mapper.readTree(get(SERVER_PORT_1, "/eureka/apps/XML-APP", "application/json").body())
                .get("application");
        assertEquals("xml-1", xmlApp.get("instance").get(0).get("instanceId").asString());
        assertEquals(9099, xmlApp.get("instance").get(0).get("port").get("$").asInt());
        assertEquals("north", xmlApp.get("instance").get(0).get("metadata").get("region").asString());

        // Validation failures
        assertEquals(400, post(SERVER_PORT_1, "/eureka/apps/DEMO-APP", "application/json",
                instanceJson("bad-1", "OTHER-APP", "localhost", "127.0.0.1", 8080, "UP")).statusCode());
        assertEquals(400, post(SERVER_PORT_1, "/eureka/apps/DEMO-APP", "application/json", "{not-json").statusCode());
        assertEquals(400, post(SERVER_PORT_1, "/eureka/apps/DEMO-APP", "application/json",
                "{\"instance\":{\"hostName\":\"h\",\"app\":\"DEMO-APP\",\"ipAddr\":\"1.2.3.4\",\"dataCenterInfo\":{\"name\":\"MyOwn\"}}}").statusCode());

        // Renewal: 200 with matching/older timestamp, 404 when the client timestamp is newer, 404 when missing
        assertEquals(200, put(SERVER_PORT_1, "/eureka/apps/DEMO-APP/demo-1?status=UP&lastDirtyTimestamp=" + dirtyTimestamp).statusCode());
        assertEquals(404, put(SERVER_PORT_1, "/eureka/apps/DEMO-APP/demo-1?status=UP&lastDirtyTimestamp=" + (Long.parseLong(dirtyTimestamp) + 5000)).statusCode());
        assertEquals(404, put(SERVER_PORT_1, "/eureka/apps/DEMO-APP/nope?status=UP").statusCode());

        // Status override (OUT_OF_SERVICE), hashcode reflects the status change
        HttpResponse<String> statusResponse = put(SERVER_PORT_1,
                "/eureka/apps/DEMO-APP/demo-1/status?value=OUT_OF_SERVICE&lastDirtyTimestamp=" + dirtyTimestamp);
        assertEquals(200, statusResponse.statusCode());
        JsonNode down = mapper.readTree(get(SERVER_PORT_1, "/eureka/apps/DEMO-APP/demo-1", "application/json").body()).get("instance");
        assertEquals("OUT_OF_SERVICE", down.get("status").asString());
        assertEquals("OUT_OF_SERVICE", down.get("overriddenStatus").asString());
        assertEquals(200, put(SERVER_PORT_1, "/eureka/apps/DEMO-APP/demo-1/status?value=UP").statusCode());
        assertEquals(400, put(SERVER_PORT_1, "/eureka/apps/DEMO-APP/demo-1/status?value=BOGUS").statusCode());
        assertEquals(404, put(SERVER_PORT_1, "/eureka/apps/DEMO-APP/missing/status?value=UP").statusCode());

        // Metadata merge
        assertEquals(200, put(SERVER_PORT_1, "/eureka/apps/DEMO-APP/demo-1/metadata?version=2&extra=abc").statusCode());
        JsonNode metaInstance = mapper.readTree(get(SERVER_PORT_1, "/eureka/apps/DEMO-APP/demo-1", "application/json").body()).get("instance");
        assertEquals("z1", metaInstance.get("metadata").get("zone").asString());
        assertEquals("2", metaInstance.get("metadata").get("version").asString());
        assertEquals("abc", metaInstance.get("metadata").get("extra").asString());
        assertEquals(404, put(SERVER_PORT_1, "/eureka/apps/DEMO-APP/missing/metadata?k=v").statusCode());

        // Delete status override -> UNKNOWN; renewal then asks the client to re-register (404)
        assertEquals(200, delete(SERVER_PORT_1, "/eureka/apps/DEMO-APP/demo-1/status").statusCode());
        JsonNode unknown = mapper.readTree(get(SERVER_PORT_1, "/eureka/apps/DEMO-APP/demo-1", "application/json").body()).get("instance");
        assertEquals("UNKNOWN", unknown.get("status").asString());
        assertEquals("UNKNOWN", unknown.get("overriddenStatus").asString());
        assertEquals(404, put(SERVER_PORT_1, "/eureka/apps/DEMO-APP/demo-1?status=UP").statusCode());
        // Re-register restores UP
        assertEquals(204, post(SERVER_PORT_1, "/eureka/apps/DEMO-APP", "application/json",
                instanceJson("demo-1", "DEMO-APP", "localhost", "127.0.0.1", 8080, "UP")).statusCode());
        JsonNode restored = mapper.readTree(get(SERVER_PORT_1, "/eureka/apps/DEMO-APP/demo-1", "application/json").body()).get("instance");
        assertEquals("UP", restored.get("status").asString());

        // Cancel and cancel-again
        assertEquals(200, delete(SERVER_PORT_1, "/eureka/apps/DEMO-APP/demo-1").statusCode());
        assertEquals(404, get(SERVER_PORT_1, "/eureka/apps/DEMO-APP/demo-1", "application/json").statusCode());
        assertEquals(404, delete(SERVER_PORT_1, "/eureka/apps/DEMO-APP/demo-1").statusCode());
        assertEquals(404, get(SERVER_PORT_1, "/eureka/apps/DEMO-APP", "application/json").statusCode());
    }

    @Test
    void deltaQueueReportsAddedModifiedDeletedAndMatchesFullReconcileHash() throws Exception {
        assertEquals(204, post(SERVER_PORT_1, "/eureka/apps/DELTA-APP", "application/json",
                instanceJson("delta-1", "DELTA-APP", "localhost", "127.0.0.1", 8111, "UP")).statusCode());

        // ADDED delta entry
        JsonNode delta = mapper.readTree(get(SERVER_PORT_1, "/eureka/apps/delta", "application/json").body())
                .get("applications");
        JsonNode added = findInstance(delta, "DELTA-APP", "delta-1");
        assertNotNull(added);
        assertEquals("ADDED", added.get("actionType").asString());
        JsonNode full = mapper.readTree(get(SERVER_PORT_2, "/eureka/apps/", "application/json").body()).get("applications");
        assertEquals(full.get("apps__hashcode").asString(), delta.get("apps__hashcode").asString(),
                "delta apps__hashcode must equal the full-registry reconcile hash");

        // MODIFIED delta entry
        assertEquals(200, put(SERVER_PORT_1, "/eureka/apps/DELTA-APP/delta-1/status?value=OUT_OF_SERVICE").statusCode());
        JsonNode deltaModified = mapper.readTree(get(SERVER_PORT_1, "/eureka/apps/delta", "application/json").body()).get("applications");
        JsonNode modified = findInstance(deltaModified, "DELTA-APP", "delta-1");
        assertNotNull(modified);
        assertEquals("MODIFIED", modified.get("actionType").asString());
        assertEquals("OUT_OF_SERVICE", modified.get("status").asString());
        JsonNode fullAfterStatus = mapper.readTree(get(SERVER_PORT_1, "/eureka/apps/", "application/json").body()).get("applications");
        assertTrue(fullAfterStatus.get("apps__hashcode").asString().contains("OUT_OF_SERVICE_1_"),
                "hashcode should count OUT_OF_SERVICE: " + fullAfterStatus.get("apps__hashcode").asString());
        assertEquals(fullAfterStatus.get("apps__hashcode").asString(), deltaModified.get("apps__hashcode").asString());

        // DELETED delta entry
        assertEquals(200, delete(SERVER_PORT_1, "/eureka/apps/DELTA-APP/delta-1").statusCode());
        JsonNode deltaDeleted = mapper.readTree(get(SERVER_PORT_1, "/eureka/apps/delta", "application/json").body()).get("applications");
        JsonNode deleted = findInstance(deltaDeleted, "DELTA-APP", "delta-1");
        assertNotNull(deleted);
        assertEquals("DELETED", deleted.get("actionType").asString());
        JsonNode fullAfterDelete = mapper.readTree(get(SERVER_PORT_1, "/eureka/apps/", "application/json").body()).get("applications");
        assertNull(findInstance(fullAfterDelete, "DELTA-APP", "delta-1"));
        assertEquals(fullAfterDelete.get("apps__hashcode").asString(), deltaDeleted.get("apps__hashcode").asString());

        // XML delta carries the single-underscore keys and actionType element
        String xmlDelta = get(SERVER_PORT_2, "/eureka/apps/delta", "application/xml").body();
        assertTrue(xmlDelta.contains("<versions_delta>"), xmlDelta);
        assertTrue(xmlDelta.contains("<actionType>DELETED</actionType>"), xmlDelta);
        assertTrue(xmlDelta.contains("<name>DELTA-APP</name>"), xmlDelta);
    }

    @Test
    void expiresLeaseAfterFixedDurationAndAnnouncesDeletion() throws Exception {
        long registeredAt = System.currentTimeMillis();
        assertEquals(204, post(SERVER_PORT_1, "/eureka/apps/EXPIRE-APP", "application/json",
                instanceJson("expire-1", "EXPIRE-APP", "localhost", "127.0.0.1", 8222, "UP")).statusCode());
        assertNotNull(findInstance(mapper.readTree(get(SERVER_PORT_1, "/eureka/apps/", "application/json").body())
                .get("applications"), "EXPIRE-APP", "expire-1"));

        JsonNode expiredInstance = null;
        long deadline = System.currentTimeMillis() + (LEASE_SECONDS + 4L) * 1000L;
        while (System.currentTimeMillis() < deadline) {
            JsonNode apps = mapper.readTree(get(SERVER_PORT_2, "/eureka/apps/", "application/json").body())
                    .get("applications");
            expiredInstance = findInstance(apps, "EXPIRE-APP", "expire-1");
            if (expiredInstance == null) {
                break;
            }
            Thread.sleep(100);
        }
        assertNull(expiredInstance, "instance should have been evicted after the fixed lease duration");
        assertTrue(System.currentTimeMillis() - registeredAt >= LEASE_SECONDS * 1000L - 200L);

        JsonNode delta = mapper.readTree(get(SERVER_PORT_1, "/eureka/apps/delta", "application/json").body())
                .get("applications");
        JsonNode deleted = findInstance(delta, "EXPIRE-APP", "expire-1");
        assertNotNull(deleted, "lease eviction must be visible in the delta queue");
        assertEquals("DELETED", deleted.get("actionType").asString());
        JsonNode full = mapper.readTree(get(SERVER_PORT_1, "/eureka/apps/", "application/json").body()).get("applications");
        assertEquals(full.get("apps__hashcode").asString(), delta.get("apps__hashcode").asString());
    }

    @Test
    void managementIsOnlyOnIndexPortAndOverviewUsesVisitorHost() throws Exception {
        assertEquals(204, post(SERVER_PORT_1, "/eureka/apps/OVERVIEW-APP", "application/json",
                instanceJson("overview-1", "OVERVIEW-APP", "localhost", "127.0.0.1", 8333, "UP")).statusCode());

        HttpResponse<String> instances = get(indexPort, "/api/plugins/eureka/instances");
        assertEquals(200, instances.statusCode());
        assertTrue(instances.body().contains("OVERVIEW-APP"));
        assertEquals(404, get(SERVER_PORT_1, "/api/plugins/eureka/instances").statusCode());
        assertEquals(404, get(SERVER_PORT_2, "/api/plugins/eureka/instances").statusCode());

        HttpResponse<String> page = get(indexPort, "/pages/eureka/index.html");
        assertEquals(200, page.statusCode());
        assertTrue(page.body().contains("Eureka 实例列表"));
        assertEquals(404, get(SERVER_PORT_1, "/pages/eureka/index.html").statusCode());

        HttpRequest overviewRequest = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + indexPort + "/api/overview"))
                .header("X-Forwarded-Host", "192.168.9.9").timeout(Duration.ofSeconds(5)).GET().build();
        HttpResponse<String> overviewResponse = http.send(overviewRequest, HttpResponse.BodyHandlers.ofString());
        JsonNode overview = mapper.readTree(overviewResponse.body());
        JsonNode eureka = null;
        for (JsonNode plugin : overview.get("plugins")) {
            if ("eureka".equals(plugin.get("id").asString())) {
                eureka = plugin;
            }
        }
        assertNotNull(eureka);
        String expectedZone = "http://192.168.9.9:" + SERVER_PORT_1 + "/eureka/,http://192.168.9.9:" + SERVER_PORT_2 + "/eureka/";
        String zone = null;
        for (JsonNode endpoint : eureka.get("modes").get(0).get("endpoints")) {
            if ("eureka.client.service-url.defaultZone".equals(endpoint.get("label").asString())) {
                zone = endpoint.get("value").asString();
            }
        }
        assertEquals(expectedZone, zone);
        HttpResponse<String> llms = http.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + indexPort + "/llms.txt"))
                .header("X-Forwarded-Host", "192.168.9.9")
                .timeout(Duration.ofSeconds(5)).GET().build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, llms.statusCode());
        assertTrue(llms.body().contains(expectedZone));
    }

    @Test
    void managementDeleteResetRecordDeletedDeltaAndUseUnifiedErrors() throws Exception {
        String app = "ADMIN-DEL-APP";
        assertEquals(204, post(SERVER_PORT_1, "/eureka/apps/" + app, "application/json",
                instanceJson("del-1", app, "localhost", "127.0.0.1", 8334, "UP")).statusCode());
        assertEquals(204, post(SERVER_PORT_2, "/eureka/apps/" + app, "application/json",
                instanceJson("del-2", app, "localhost", "127.0.0.1", 8335, "UP")).statusCode());

        HttpResponse<String> deleted = delete(indexPort, "/api/plugins/eureka/instances/admin-del-app/del-1");
        assertEquals(200, deleted.statusCode(), deleted.body());
        JsonNode deletedBody = mapper.readTree(deleted.body());
        assertTrue(deletedBody.get("deleted").asBoolean());
        assertEquals(app, deletedBody.get("app").asString());
        assertEquals("del-1", deletedBody.get("instanceId").asString());
        HttpResponse<String> again = delete(indexPort, "/api/plugins/eureka/instances/admin-del-app/del-1");
        assertEquals(200, again.statusCode());
        assertFalse(mapper.readTree(again.body()).get("deleted").asBoolean());
        JsonNode full = mapper.readTree(get(SERVER_PORT_2, "/eureka/apps/", "application/json").body())
                .get("applications");
        assertNull(findInstance(full, app, "del-1"));
        assertNotNull(findInstance(full, app, "del-2"));
        JsonNode delta = mapper.readTree(get(SERVER_PORT_1, "/eureka/apps/delta", "application/json").body())
                .get("applications");
        JsonNode deltaDeleted = findInstance(delta, app, "del-1");
        assertNotNull(deltaDeleted, delta.toString());
        assertEquals("DELETED", deltaDeleted.get("actionType").asString());

        // Unified 400 error shape for an empty/invalid path segment via encoded whitespace
        HttpResponse<String> bad = delete(indexPort, "/api/plugins/eureka/instances/%20/del-1");
        assertEquals(400, bad.statusCode(), bad.body());
        JsonNode badBody = mapper.readTree(bad.body());
        assertEquals("bad_request", badBody.get("code").asString());
        assertTrue(badBody.get("message").asString().contains("required"));

        // reset removes every instance and records DELETED delta entries
        HttpResponse<String> reset = post(indexPort, "/api/plugins/eureka/reset", "application/json", "{}");
        assertEquals(200, reset.statusCode(), reset.body());
        JsonNode resetBody = mapper.readTree(reset.body());
        assertTrue(resetBody.get("reset").asBoolean());
        assertTrue(resetBody.get("removed").asInt() >= 1);
        assertEquals(0, mapper.readTree(get(indexPort, "/api/plugins/eureka/instances").body()).size());
        JsonNode deltaAfterReset = mapper.readTree(
                get(SERVER_PORT_1, "/eureka/apps/delta", "application/json").body()).get("applications");
        JsonNode resetDeleted = findInstance(deltaAfterReset, app, "del-2");
        assertNotNull(resetDeleted, deltaAfterReset.toString());
        assertEquals("DELETED", resetDeleted.get("actionType").asString());
        HttpResponse<String> resetAgain = post(indexPort, "/api/plugins/eureka/reset", "application/json", "{}");
        assertEquals(200, resetAgain.statusCode());
        assertEquals(0, mapper.readTree(resetAgain.body()).get("removed").asInt());

        JsonNode manifest = mapper.readTree(get(indexPort, "/api/manifest").body());
        boolean deleteApi = false;
        boolean resetApi = false;
        for (JsonNode api : manifest.get("managementApis")) {
            if (!"eureka".equals(api.get("pluginId").asString())) {
                continue;
            }
            if ("DELETE".equals(api.get("method").asString())
                    && "/api/plugins/eureka/instances/{app}/{instanceId}".equals(api.get("path").asString())) {
                deleteApi = true;
            }
            if ("POST".equals(api.get("method").asString())
                    && "/api/plugins/eureka/reset".equals(api.get("path").asString())) {
                resetApi = true;
            }
        }
        assertTrue(deleteApi && resetApi, manifest.get("managementApis").toString());
        JsonNode openapi = mapper.readTree(get(indexPort, "/api/openapi.json").body());
        JsonNode schemas = openapi.get("components").get("schemas");
        assertTrue(schemas.has("ErrorResponse") && schemas.has("EurekaInstance"), schemas.toString());
        JsonNode deleteOp = openapi.get("paths").get("/api/plugins/eureka/instances/{app}/{instanceId}")
                .get("delete");
        JsonNode deleteSchema = deleteOp.get("responses").get("200").get("content")
                .get("application/json").get("schema");
        assertEquals("object", deleteSchema.get("type").asString());
        assertTrue(deleteSchema.get("required").toString().contains("deleted"), deleteSchema.toString());
        assertEquals("#/components/schemas/ErrorResponse",
                deleteOp.get("responses").get("default").get("content").get("application/json")
                        .get("schema").get("$ref").asString());
    }

    // ------------------------------------------------------------------ helpers

    private String instanceJson(String instanceId, String app, String hostName, String ipAddr, int port, String status) {
        return "{\"instance\":{"
                + "\"instanceId\":\"" + instanceId + "\","
                + "\"hostName\":\"" + hostName + "\","
                + "\"app\":\"" + app + "\","
                + "\"ipAddr\":\"" + ipAddr + "\","
                + "\"status\":\"" + status + "\","
                + "\"overriddenStatus\":\"UNKNOWN\","
                + "\"port\":{\"$\":" + port + ",\"@enabled\":\"true\"},"
                + "\"securePort\":{\"$\":443,\"@enabled\":\"false\"},"
                + "\"countryId\":1,"
                + "\"dataCenterInfo\":{\"@class\":\"com.netflix.appinfo.InstanceInfo$DefaultDataCenterInfo\",\"name\":\"MyOwn\"},"
                + "\"leaseInfo\":{\"renewalIntervalInSecs\":30,\"durationInSecs\":90,\"registrationTimestamp\":0,"
                + "\"lastRenewalTimestamp\":0,\"evictionTimestamp\":0,\"serviceUpTimestamp\":0},"
                + "\"metadata\":{\"zone\":\"z1\"},"
                + "\"homePageUrl\":\"http://" + hostName + ":" + port + "/\","
                + "\"statusPageUrl\":\"http://" + hostName + ":" + port + "/info\","
                + "\"healthCheckUrl\":\"http://" + hostName + ":" + port + "/health\","
                + "\"vipAddress\":\"" + app + "\","
                + "\"secureVipAddress\":\"" + app + "\","
                + "\"isCoordinatingDiscoveryServer\":\"false\","
                + "\"lastUpdatedTimestamp\":\"" + System.currentTimeMillis() + "\","
                + "\"lastDirtyTimestamp\":\"" + System.currentTimeMillis() + "\""
                + "}}";
    }

    private static JsonNode findInstance(JsonNode applications, String appName, String instanceId) {
        for (JsonNode app : applications.get("application")) {
            if (appName.equals(app.get("name").asString())) {
                for (JsonNode instance : app.get("instance")) {
                    if (instanceId.equals(instance.get("instanceId").asString())) {
                        return instance;
                    }
                }
            }
        }
        return null;
    }

    private HttpResponse<String> get(int port, String path, String accept) throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
                .timeout(Duration.ofSeconds(5)).GET();
        if (accept != null) {
            builder.header("Accept", accept);
        }
        return http.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> get(int port, String path) throws Exception {
        return get(port, path, "application/json");
    }

    private HttpResponse<String> post(int port, String path, String contentType, String body) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
                .timeout(Duration.ofSeconds(5))
                .header("Content-Type", contentType)
                .header("Accept", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8)).build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> put(int port, String path, String body) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
                .timeout(Duration.ofSeconds(5))
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString(body == null ? "{}" : body, StandardCharsets.UTF_8)).build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> put(int port, String path) throws Exception {
        return put(port, path, null);
    }

    private HttpResponse<String> delete(int port, String path) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
                .timeout(Duration.ofSeconds(5)).DELETE().build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }
}
