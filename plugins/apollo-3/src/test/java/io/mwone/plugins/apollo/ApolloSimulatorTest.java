package io.mwone.plugins.apollo;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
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
 * HTTP-level protocol regression for the Apollo module: Config Service reads, 304 handling,
 * shared store across ports, meta discovery, long polling (immediate + timeout) and port
 * isolation. The official-client regression lives in {@link ApolloClientE2ETest}.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ApolloSimulatorTest {

    private static final int CONFIG_PORT_1;
    private static final int CONFIG_PORT_2;
    private static final int ADMIN_PORT;
    private static final long LONG_POLL_TIMEOUT_MS = 1200L;
    private static final Path DATA_DIR;

    static {
        int[] ports = TestPorts.allocate(3);
        CONFIG_PORT_1 = ports[0];
        CONFIG_PORT_2 = ports[1];
        ADMIN_PORT = ports[2];
        DATA_DIR = tempDir();
    }

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("server.port", () -> "0");
        registry.add("sim.plugins.apollo-3.data-dir", () -> DATA_DIR.toString());
        registry.add("sim.plugins.apollo-3.config-service-ports", () -> CONFIG_PORT_1 + "," + CONFIG_PORT_2);
        registry.add("sim.plugins.apollo-3.admin-service-ports", () -> String.valueOf(ADMIN_PORT));
        registry.add("sim.plugins.apollo-3.long-poll-timeout-ms", () -> String.valueOf(LONG_POLL_TIMEOUT_MS));
    }

    private static Path tempDir() {
        try {
            return Files.createTempDirectory("mw-apollo-sim-test-");
        } catch (java.io.IOException e) {
            throw new IllegalStateException(e);
        }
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
    void servesPropertiesFromEveryConfigPortAndHonoursReleaseKey() throws Exception {
        String content = "greeting=hello\n"
                + "server.port = 8081\n"
                + "# comment line\n"
                + "! another comment\n"
                + "jdbc.url=jdbc:mysql://localhost:3306/demo?useUnicode=true\n"
                + "escaped\\ key=line1\\nline2\n";
        JsonNode published = publish(indexPort, "demo-app", "default", "application", content);
        String releaseKey = published.get("releaseKey").asString();
        assertNotNull(releaseKey);
        assertEquals("properties", published.get("format").asString());

        HttpResponse<String> first = get(CONFIG_PORT_1,
                "/configs/demo-app/default/application?releaseKey=-1");
        assertEquals(200, first.statusCode());
        JsonNode config = mapper.readTree(first.body());
        assertEquals("demo-app", config.get("appId").asString());
        assertEquals("default", config.get("cluster").asString());
        assertEquals("application", config.get("namespaceName").asString());
        assertEquals(releaseKey, config.get("releaseKey").asString());
        JsonNode configurations = config.get("configurations");
        assertEquals("hello", configurations.get("greeting").asString());
        assertEquals("8081", configurations.get("server.port").asString());
        assertEquals("jdbc:mysql://localhost:3306/demo?useUnicode=true", configurations.get("jdbc.url").asString());
        assertEquals("line1\nline2", configurations.get("escaped key").asString());
        assertFalse(configurations.has("comment"));

        // Same releaseKey -> 304
        HttpResponse<String> notModified = get(CONFIG_PORT_1,
                "/configs/demo-app/default/application?releaseKey=" + encode(releaseKey));
        assertEquals(304, notModified.statusCode());
        assertEquals("", notModified.body());

        // Second Config Service port sees the exact same store and release
        HttpResponse<String> second = get(CONFIG_PORT_2,
                "/configs/demo-app/default/application?releaseKey=-1");
        assertEquals(200, second.statusCode());
        assertEquals(releaseKey, mapper.readTree(second.body()).get("releaseKey").asString());

        // A new publish changes the releaseKey and is immediately visible
        JsonNode republished = publish(indexPort, "demo-app", "default", "application", "greeting=updated\n");
        String newKey = republished.get("releaseKey").asString();
        assertNotEquals(releaseKey, newKey);
        HttpResponse<String> updated = get(CONFIG_PORT_1,
                "/configs/demo-app/default/application?releaseKey=" + encode(releaseKey));
        assertEquals(200, updated.statusCode());
        assertEquals("updated", mapper.readTree(updated.body()).get("configurations").get("greeting").asString());
    }

    @Test
    void returns404ForUnknownConfigAnd400ForInvalidNamespace() throws Exception {
        HttpResponse<String> missing = get(CONFIG_PORT_1, "/configs/no-such-app/default/application");
        assertEquals(404, missing.statusCode());

        HttpResponse<String> invalid = get(CONFIG_PORT_1, "/configs/demo-app/default/bad$name");
        assertEquals(400, invalid.statusCode());

        HttpResponse<String> invalidPublish = put(indexPort,
                "/api/plugins/apollo-3/configs/demo-app/default/bad$name", "{\"content\":\"x=1\"}");
        assertEquals(400, invalidPublish.statusCode());
    }

    @Test
    void supportsFileNamespacesAndDefaultClusterFallback() throws Exception {
        String yaml = "server:\n  name: demo\n  port: 9090\n";
        publish(indexPort, "file-app", "default", "app.yaml", yaml);

        HttpResponse<String> response = get(CONFIG_PORT_1, "/configs/file-app/dev/app.yaml?releaseKey=-1");
        assertEquals(200, response.statusCode());
        JsonNode config = mapper.readTree(response.body());
        // No "dev" cluster: Apollo falls back to the default cluster
        assertEquals("default", config.get("cluster").asString());
        assertEquals("app.yaml", config.get("namespaceName").asString());
        assertEquals(yaml, config.get("configurations").get("content").asString());
        assertFalse(config.get("configurations").has("server"));

        publish(indexPort, "file-app", "default", "application", "a=1\n");
        HttpResponse<String> withSuffix = get(CONFIG_PORT_1,
                "/configs/file-app/default/application.properties?releaseKey=-1");
        assertEquals(200, withSuffix.statusCode());
        JsonNode suffixConfig = mapper.readTree(withSuffix.body());
        assertEquals("application.properties", suffixConfig.get("namespaceName").asString());
        assertEquals("1", suffixConfig.get("configurations").get("a").asString());
    }

    @Test
    void longPollingReturnsImmediatelyForChangedNamespaceAndNotifiesOnPublish() throws Exception {
        publish(indexPort, "poll-app", "default", "application", "k=v1\n");
        String immediateUrl = notificationsUrl(CONFIG_PORT_1, "poll-app", "default", "[{\"namespaceName\":\"application\",\"notificationId\":-1}]");
        HttpResponse<String> immediate = getAbsolute(immediateUrl);
        assertEquals(200, immediate.statusCode());
        JsonNode list = mapper.readTree(immediate.body());
        assertTrue(list.isArray());
        assertEquals(1, list.size());
        assertEquals("application", list.get(0).get("namespaceName").asString());
        long currentId = list.get(0).get("notificationId").asLong();
        assertTrue(currentId > 0);

        // Up-to-date client: the poll waits for the timeout, then answers 304
        String upToDateJson = "[{\"namespaceName\":\"application\",\"notificationId\":" + currentId + "}]";
        long start = System.nanoTime();
        HttpResponse<String> timedOut = getAbsolute(notificationsUrl(CONFIG_PORT_1, "poll-app", "default", upToDateJson));
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        assertEquals(304, timedOut.statusCode());
        assertTrue(elapsedMs >= LONG_POLL_TIMEOUT_MS - 150, "long poll returned too early: " + elapsedMs + "ms");

        // Long poll in flight, then publish: must return promptly with the new notification id
        CompletableFuture<HttpResponse<String>> pending = http.sendAsync(
                HttpRequest.newBuilder(URI.create(notificationsUrl(CONFIG_PORT_2, "poll-app", "default", upToDateJson)))
                        .timeout(Duration.ofSeconds(10)).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        Thread.sleep(250);
        publish(indexPort, "poll-app", "default", "application", "k=v2\n");
        HttpResponse<String> notified = pending.get(5, TimeUnit.SECONDS);
        assertEquals(200, notified.statusCode());
        JsonNode changed = mapper.readTree(notified.body());
        assertEquals(1, changed.size());
        assertEquals("application", changed.get(0).get("namespaceName").asString());
        long newId = changed.get(0).get("notificationId").asLong();
        assertTrue(newId > currentId);
    }

    @Test
    void exposesMetaServicesOnEveryPortUsingTheVisitorHost() throws Exception {
        HttpRequest configMeta = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + CONFIG_PORT_1 + "/services/config"))
                .header("X-Forwarded-Host", "10.9.8.7:9999").timeout(Duration.ofSeconds(5)).GET().build();
        HttpResponse<String> configResponse = http.send(configMeta, HttpResponse.BodyHandlers.ofString());
        assertEquals(200, configResponse.statusCode());
        JsonNode services = mapper.readTree(configResponse.body());
        assertEquals(2, services.size());
        assertEquals("apollo-configservice", services.get(0).get("appName").asString());
        String firstUrl = services.get(0).get("homepageUrl").asString();
        assertTrue(firstUrl.startsWith("http://10.9.8.7:"), firstUrl);
        assertTrue(firstUrl.endsWith("/"), firstUrl);
        assertTrue(services.get(0).get("instanceId").asString().startsWith("10.9.8.7:"));

        HttpRequest adminMeta = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + ADMIN_PORT + "/services/admin"))
                .timeout(Duration.ofSeconds(5)).GET().build();
        HttpResponse<String> adminResponse = http.send(adminMeta, HttpResponse.BodyHandlers.ofString());
        assertEquals(200, adminResponse.statusCode());
        JsonNode adminServices = mapper.readTree(adminResponse.body());
        assertEquals(1, adminServices.size());
        assertEquals("apollo-adminservice", adminServices.get(0).get("appName").asString());
        assertTrue(adminServices.get(0).get("homepageUrl").asString().contains("127.0.0.1:" + ADMIN_PORT));

        // Index overview uses the visitor host and lists both config-service URLs
        HttpRequest overviewRequest = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + indexPort + "/api/overview"))
                .header("X-Forwarded-Host", "192.168.50.10:1234").timeout(Duration.ofSeconds(5)).GET().build();
        HttpResponse<String> overviewResponse = http.send(overviewRequest, HttpResponse.BodyHandlers.ofString());
        JsonNode overview = mapper.readTree(overviewResponse.body());
        assertTrue(overview.get("indexUrl").asString().startsWith("http://192.168.50.10:"));
        JsonNode plugin = findPlugin(overview, "apollo-3");
        JsonNode endpoints = plugin.get("modes").get(0).get("endpoints");
        String meta = endpointValue(endpoints, "apollo.meta");
        assertEquals("http://192.168.50.10:" + CONFIG_PORT_1 + ",http://192.168.50.10:" + CONFIG_PORT_2, meta);
        assertEquals(1, plugin.get("pages").size());
    }

    @Test
    void managementIsOnlyReachableOnTheIndexPortAndPageIsServed() throws Exception {
        publish(indexPort, "mgmt-app", "default", "application", "a=b\n");
        HttpResponse<String> list = get(indexPort, "/api/plugins/apollo-3/configs");
        assertEquals(200, list.statusCode());
        assertTrue(list.body().contains("mgmt-app"));

        // Management API is blocked on data-plane ports
        assertEquals(404, get(CONFIG_PORT_1, "/api/plugins/apollo-3/configs").statusCode());
        assertEquals(404, get(CONFIG_PORT_2, "/api/plugins/apollo-3/configs").statusCode());
        assertEquals(404, get(ADMIN_PORT, "/api/plugins/apollo-3/configs").statusCode());
        // Config routes are not exposed on the admin port either
        assertEquals(404, get(ADMIN_PORT, "/configs/mgmt-app/default/application").statusCode());

        HttpResponse<String> page = get(indexPort, "/pages/apollo-3/index.html");
        assertEquals(200, page.statusCode());
        assertTrue(page.body().contains("Apollo 配置管理"));
        assertFalse(page.body().contains("\0"), "page must not put NUL characters into HTML attributes");
        assertTrue(page.body().contains("c.appId + '|' + c.cluster + '|' + c.namespace"));
        assertTrue(page.body().contains("id=\"delete-btn\""));
        assertTrue(page.body().contains("method: 'DELETE'"));
        assertEquals(404, get(CONFIG_PORT_1, "/pages/apollo-3/index.html").statusCode());
    }

    @Test
    void managementApiSupportsFormatOverrideDeleteAndAiDocs() throws Exception {
        String app = "ai-docs-" + Long.toString(System.nanoTime(), 36);
        Map<String, Object> request = new java.util.LinkedHashMap<>();
        request.put("content", "server:\\n  name: demo\\n");
        request.put("format", "yaml");
        HttpResponse<String> published = put(indexPort,
                "/api/plugins/apollo-3/configs/" + app + "/default/application",
                mapper.writeValueAsString(request));
        assertEquals(200, published.statusCode(), published.body());
        JsonNode detail = mapper.readTree(published.body());
        assertEquals("yaml", detail.get("format").asString());
        assertEquals("YAML", detail.get("formatName").asString());
        assertEquals("server:\\n  name: demo\\n", detail.get("content").asString());
        assertNotNull(detail.get("releaseKey").asString());

        JsonNode list = mapper.readTree(get(indexPort, "/api/plugins/apollo-3/configs").body());
        JsonNode summary = null;
        for (JsonNode candidate : list) {
            if (app.equals(candidate.get("appId").asString())
                    && "application".equals(candidate.get("namespace").asString())) {
                summary = candidate;
            }
        }
        assertNotNull(summary, list.toString());
        assertFalse(summary.has("content"), "list entries must be metadata-only: " + summary);
        assertEquals("yaml", summary.get("format").asString());
        assertEquals("YAML", summary.get("formatName").asString());
        assertEquals("server:\\n  name: demo\\n".length(), summary.get("size").asInt());
        assertTrue(summary.get("releaseKey").asString().equals(detail.get("releaseKey").asString()));
        assertTrue(summary.get("updatedAt").asLong() > 0);

        HttpResponse<String> deleted = delete(indexPort,
                "/api/plugins/apollo-3/configs/" + app + "/default/application");
        assertEquals(200, deleted.statusCode(), deleted.body());
        assertTrue(mapper.readTree(deleted.body()).get("deleted").asBoolean());
        HttpResponse<String> deletedAgain = delete(indexPort,
                "/api/plugins/apollo-3/configs/" + app + "/default/application");
        assertEquals(200, deletedAgain.statusCode());
        assertFalse(mapper.readTree(deletedAgain.body()).get("deleted").asBoolean());
        assertEquals(404, get(indexPort,
                "/api/plugins/apollo-3/configs/" + app + "/default/application").statusCode());
        assertEquals(404, get(CONFIG_PORT_1, "/configs/" + app + "/default/application").statusCode());

        JsonNode manifest = mapper.readTree(get(indexPort, "/api/manifest").body());
        boolean listApi = false;
        boolean detailApi = false;
        boolean publishApi = false;
        boolean deleteApi = false;
        for (JsonNode api : manifest.get("managementApis")) {
            if (!"apollo-3".equals(api.get("pluginId").asString())) {
                continue;
            }
            String method = api.get("method").asString();
            String path = api.get("path").asString();
            if ("GET".equals(method) && "/api/plugins/apollo-3/configs".equals(path)) {
                listApi = true;
            }
            if ("GET".equals(method) && path.endsWith("/configs/{appId}/{cluster}/{namespace}")) {
                detailApi = true;
            }
            if ("PUT".equals(method) && path.endsWith("/configs/{appId}/{cluster}/{namespace}")) {
                publishApi = true;
            }
            if ("DELETE".equals(method) && path.endsWith("/configs/{appId}/{cluster}/{namespace}")) {
                deleteApi = true;
            }
        }
        assertTrue(listApi && detailApi && publishApi && deleteApi, manifest.get("managementApis").toString());
        assertTrue(manifest.get("managementExamples").get("apollo-3").size() >= 3);
        assertFalse(manifest.get("managementExamples").toString().contains("{{indexUrl}}"));

        JsonNode openapi = mapper.readTree(get(indexPort, "/api/openapi.json").body());
        assertEquals("3.0.3", openapi.get("openapi").asString());
        assertTrue(openapi.get("paths").has("/api/plugins/apollo-3/configs"));
        JsonNode configPath = openapi.get("paths").get("/api/plugins/apollo-3/configs/{appId}/{cluster}/{namespace}");
        assertTrue(configPath.has("get") && configPath.has("put") && configPath.has("delete"));
        assertTrue(configPath.get("put").get("requestBody").get("content").has("application/json"));

        HttpResponse<String> llms = get(indexPort, "/llms.txt");
        assertEquals(200, llms.statusCode());
        String text = llms.body();
        assertTrue(text.contains("indexUrl: http://127.0.0.1:" + indexPort), text);
        assertTrue(text.contains("## 管理 API"));
        assertTrue(text.contains("DELETE /api/plugins/apollo-3/configs/{appId}/{cluster}/{namespace}"));
        assertTrue(text.contains("curl -sS -X PUT"));
        assertTrue(text.contains("/api/openapi.json"));
        assertTrue(text.contains("releaseKey"));
        assertFalse(text.contains("{{indexUrl}}"));
    }

    @Test
    void deleteAndResetWakeLongPollersBatchDeleteAndUnifiedErrors() throws Exception {
        String app = "wake-" + Long.toString(System.nanoTime(), 36);
        publish(indexPort, app, "default", "application", "k=v1\n");
        HttpResponse<String> initial = getAbsolute(notificationsUrl(
                CONFIG_PORT_1, app, "default",
                "[{\"namespaceName\":\"application\",\"notificationId\":-1}]"));
        assertEquals(200, initial.statusCode());
        long currentId = mapper.readTree(initial.body()).get(0).get("notificationId").asLong();
        String upToDate = "[{\"namespaceName\":\"application\",\"notificationId\":" + currentId + "}]";

        // DELETE wakes matching long-poll waiters promptly with a newer notification id
        CompletableFuture<HttpResponse<String>> deleting = http.sendAsync(
                HttpRequest.newBuilder(URI.create(notificationsUrl(CONFIG_PORT_2, app, "default", upToDate)))
                        .timeout(Duration.ofSeconds(10)).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        Thread.sleep(250);
        assertEquals(200, delete(indexPort,
                "/api/plugins/apollo-3/configs/" + app + "/default/application").statusCode());
        HttpResponse<String> deleteWake = deleting.get(5, TimeUnit.SECONDS);
        assertEquals(200, deleteWake.statusCode(), deleteWake.body());
        long afterDeleteId = mapper.readTree(deleteWake.body()).get(0).get("notificationId").asLong();
        assertTrue(afterDeleteId > currentId);
        assertEquals(404, get(CONFIG_PORT_1, "/configs/" + app + "/default/application").statusCode());

        // Unified error format on 404 and 400
        HttpResponse<String> missing = get(indexPort,
                "/api/plugins/apollo-3/configs/" + app + "/default/application");
        assertEquals(404, missing.statusCode());
        JsonNode missingBody = mapper.readTree(missing.body());
        assertEquals("not_found", missingBody.get("code").asString());
        assertTrue(missingBody.get("message").asString().contains("配置不存在"));
        HttpResponse<String> badToken = get(indexPort, "/api/plugins/apollo-3/configs/bad$app/default/application");
        assertEquals(400, badToken.statusCode());
        assertEquals("bad_request", mapper.readTree(badToken.body()).get("code").asString());

        // reset on a missing exact config creates a new empty config with a fresh releaseId/releaseKey
        HttpResponse<String> resetMissing = post(indexPort,
                "/api/plugins/apollo-3/configs/" + app + "/default/application/reset", "{}");
        assertEquals(200, resetMissing.statusCode(), resetMissing.body());
        JsonNode resetMissingBody = mapper.readTree(resetMissing.body());
        assertEquals("", resetMissingBody.get("content").asString());
        assertEquals(0, resetMissingBody.get("size").asInt());
        assertEquals(200, get(indexPort, "/api/plugins/apollo-3/configs/" + app + "/default/application").statusCode());

        // reset publishes empty content, wakes waiters and clears the client-visible value
        publish(indexPort, app, "default", "application", "k=v2\n");
        // notification id is monotonic; use -1 to fetch the current id directly
        HttpResponse<String> currentResp = getAbsolute(notificationsUrl(
                CONFIG_PORT_1, app, "default",
                "[{\"namespaceName\":\"application\",\"notificationId\":-1}]"));
        long idBeforeReset = mapper.readTree(currentResp.body()).get(0).get("notificationId").asLong();
        String beforeReset = "[{\"namespaceName\":\"application\",\"notificationId\":" + idBeforeReset + "}]";
        CompletableFuture<HttpResponse<String>> resetting = http.sendAsync(
                HttpRequest.newBuilder(URI.create(notificationsUrl(CONFIG_PORT_1, app, "default", beforeReset)))
                        .timeout(Duration.ofSeconds(10)).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        Thread.sleep(250);
        HttpResponse<String> reset = post(indexPort,
                "/api/plugins/apollo-3/configs/" + app + "/default/application/reset", "{}");
        assertEquals(200, reset.statusCode(), reset.body());
        JsonNode resetDetail = mapper.readTree(reset.body());
        assertEquals("", resetDetail.get("content").asString());
        HttpResponse<String> resetWake = resetting.get(5, TimeUnit.SECONDS);
        assertEquals(200, resetWake.statusCode(), resetWake.body());
        assertTrue(mapper.readTree(resetWake.body()).get(0).get("notificationId").asLong() > idBeforeReset);
        JsonNode clientConfig = mapper.readTree(
                get(CONFIG_PORT_1, "/configs/" + app + "/default/application").body());
        assertEquals(0, clientConfig.get("configurations").size());

        // Batch delete by appId (+ optional cluster) removes matching configs in one call
        publish(indexPort, app, "default", "application", "a=1\n");
        publish(indexPort, app, "default", "feature.yaml", "feature: true\n");
        publish(indexPort, app, "other", "application", "b=2\n");
        HttpResponse<String> batch = delete(indexPort,
                "/api/plugins/apollo-3/configs?appId=" + app + "&cluster=default");
        assertEquals(200, batch.statusCode(), batch.body());
        JsonNode batchBody = mapper.readTree(batch.body());
        assertEquals(2, batchBody.get("deleted").asInt());
        assertEquals(2, batchBody.get("configs").size());
        assertEquals(404, get(indexPort,
                "/api/plugins/apollo-3/configs/" + app + "/default/application").statusCode());
        assertEquals(404, get(indexPort,
                "/api/plugins/apollo-3/configs/" + app + "/default/feature.yaml").statusCode());
        assertEquals(200, get(indexPort,
                "/api/plugins/apollo-3/configs/" + app + "/other/application").statusCode());
        HttpResponse<String> batchRemaining = delete(indexPort,
                "/api/plugins/apollo-3/configs?appId=" + app);
        assertEquals(200, batchRemaining.statusCode(), batchRemaining.body());
        assertEquals(1, mapper.readTree(batchRemaining.body()).get("deleted").asInt());
        HttpResponse<String> batchEmpty = delete(indexPort,
                "/api/plugins/apollo-3/configs?appId=" + app);
        assertEquals(200, batchEmpty.statusCode());
        assertEquals(0, mapper.readTree(batchEmpty.body()).get("deleted").asInt());
        assertEquals(400, delete(indexPort, "/api/plugins/apollo-3/configs?cluster=default").statusCode());
    }

    @Test
    void openApiExposesReusableSchemasErrorResponsesAndDynamicServer() throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + indexPort + "/api/openapi.json"))
                .header("X-Forwarded-Host", "demo.example")
                .timeout(Duration.ofSeconds(5)).GET().build();
        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
        assertEquals(200, response.statusCode());
        JsonNode openapi = mapper.readTree(response.body());
        assertTrue(openapi.get("servers").get(0).get("url").asString().contains("demo.example:" + indexPort),
                openapi.get("servers").toString());
        JsonNode schemas = openapi.get("components").get("schemas");
        assertTrue(schemas.has("ErrorResponse"), schemas.toString());
        assertTrue(schemas.has("ApolloConfigSummary") && schemas.has("ApolloConfigDetail"));
        assertEquals("object", schemas.get("ErrorResponse").get("type").asString());
        assertTrue(schemas.get("ErrorResponse").get("required").toString().contains("code"));
        JsonNode detail = openapi.get("paths").get("/api/plugins/apollo-3/configs/{appId}/{cluster}/{namespace}");
        JsonNode notFound = detail.get("get").get("responses").get("404");
        assertEquals("#/components/schemas/ErrorResponse",
                notFound.get("content").get("application/json").get("schema").get("$ref").asString());
        JsonNode badRequest = detail.get("get").get("responses").get("400");
        assertEquals("#/components/schemas/ErrorResponse",
                badRequest.get("content").get("application/json").get("schema").get("$ref").asString());

        // Reset 200 examples are consistent (empty content, size 0) in OpenAPI, manifest and llms.txt
        JsonNode resetOp = openapi.get("paths")
                .get("/api/plugins/apollo-3/configs/{appId}/{cluster}/{namespace}/reset").get("post");
        JsonNode openapiResetExample = resetOp.get("responses").get("200").get("content")
                .get("application/json").get("example");
        assertEquals("", openapiResetExample.get("content").asString());
        assertEquals(0, openapiResetExample.get("size").asInt());
        assertEquals("#/components/schemas/ApolloConfigDetail",
                resetOp.get("responses").get("200").get("content").get("application/json")
                        .get("schema").get("$ref").asString());

        JsonNode manifest = mapper.readTree(get(indexPort, "/api/manifest").body());
        JsonNode manifestResetExample = null;
        for (JsonNode api : manifest.get("managementApis")) {
            if ("resetApolloConfig".equals(api.get("operationId").asString())) {
                for (JsonNode r : api.get("responses")) {
                    if ("200".equals(r.get("status").asString())) {
                        manifestResetExample = r.get("example");
                    }
                }
            }
        }
        assertNotNull(manifestResetExample, manifest.get("managementApis").toString());
        assertEquals("", manifestResetExample.get("content").asString());
        assertEquals(0, manifestResetExample.get("size").asInt());
        assertTrue(manifest.get("managementNotes").get("apollo-3").toString()
                .contains("does not exist it creates a new empty config"),
                manifest.get("managementNotes").toString());

        String llms = get(indexPort, "/llms.txt").body();
        int sectionStart = llms.indexOf(
                "#### POST /api/plugins/apollo-3/configs/{appId}/{cluster}/{namespace}/reset");
        assertTrue(sectionStart >= 0, llms);
        int nextSection = llms.indexOf("\n#### ", sectionStart + 10);
        String resetSection = llms.substring(sectionStart, nextSection > 0 ? nextSection : llms.length());
        int responseStart = resetSection.indexOf("Response 200:");
        int blockStart = resetSection.indexOf("```json", responseStart) + 7;
        int blockEnd = resetSection.indexOf("```", blockStart);
        JsonNode llmsResetExample = mapper.readTree(resetSection.substring(blockStart, blockEnd));
        assertEquals("", llmsResetExample.get("content").asString());
        assertEquals(0, llmsResetExample.get("size").asInt());
        assertTrue(resetSection.contains("creates a new empty config"), resetSection);
    }

    private JsonNode publish(int index, String appId, String cluster, String namespace, String content) throws Exception {
        String body = mapper.writeValueAsString(Map.of("content", content));
        HttpResponse<String> response = put(index,
                "/api/plugins/apollo-3/configs/" + encode(appId) + "/" + encode(cluster) + "/" + encode(namespace), body);
        assertEquals(200, response.statusCode(), response.body());
        return mapper.readTree(response.body());
    }

    private HttpResponse<String> get(int port, String path) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
                .timeout(Duration.ofSeconds(5)).GET().build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> getAbsolute(String url) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(10)).GET().build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> put(int port, String path, String json) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
                .timeout(Duration.ofSeconds(5))
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString(json, StandardCharsets.UTF_8)).build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> post(int port, String path, String json) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
                .timeout(Duration.ofSeconds(5))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(json, StandardCharsets.UTF_8)).build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> delete(int port, String path) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
                .timeout(Duration.ofSeconds(5)).DELETE().build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private static String notificationsUrl(int port, String appId, String cluster, String notificationsJson) {
        return "http://127.0.0.1:" + port + "/notifications/v2?appId=" + encode(appId)
                + "&cluster=" + encode(cluster)
                + "&notifications=" + encode(notificationsJson);
    }

    private static String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8);
    }

    private static JsonNode findPlugin(JsonNode overview, String id) {
        for (JsonNode plugin : overview.get("plugins")) {
            if (id.equals(plugin.get("id").asString())) {
                return plugin;
            }
        }
        throw new AssertionError("plugin not found in overview: " + id);
    }

    private static String endpointValue(JsonNode endpoints, String label) {
        for (JsonNode endpoint : endpoints) {
            if (label.equals(endpoint.get("label").asString())) {
                return endpoint.get("value").asString();
            }
        }
        throw new AssertionError("endpoint not found: " + label);
    }
}
