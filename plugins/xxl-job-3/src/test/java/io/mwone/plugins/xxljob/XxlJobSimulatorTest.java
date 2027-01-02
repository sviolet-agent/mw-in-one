package io.mwone.plugins.xxljob;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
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
 * XXL-JOB admin protocol regression: registry/token/expiry, manual trigger lifecycle,
 * callback updates (including late callbacks), record cap, page and port isolation.
 */
@SpringBootTest(classes = XxlJobTestApplication.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class XxlJobSimulatorTest {

    private static final int ADMIN_PORT;
    private static final String TOKEN = "default_token";

    static {
        ADMIN_PORT = TestPorts.allocate(1)[0];
    }

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("server.port", () -> "0");
        registry.add("sim.plugins.xxl-job-3.port", () -> String.valueOf(ADMIN_PORT));
        registry.add("sim.plugins.xxl-job-3.executor-timeout-seconds", () -> "3");
        registry.add("sim.plugins.xxl-job-3.max-records", () -> "3");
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
    void registryValidatesTokenGroupRemovesEntriesAndExpiresStaleHeartbeats() throws Exception {
        String app = uniqueApp("registry");
        String address = "http://127.0.0.1:19999/";
        String body = registryBody("EXECUTOR", app, address);

        // Missing/wrong access token: HTTP 200 + Response code 500 ("The access token is wrong.")
        HttpResponse<String> noToken = post(ADMIN_PORT, "/api/registry", null, body);
        assertEquals(200, noToken.statusCode());
        assertEquals(500, codeOf(noToken));
        assertEquals("The access token is wrong.", msgOf(noToken));
        HttpResponse<String> wrongToken = post(ADMIN_PORT, "/api/registry", "wrong-token", body);
        assertEquals(200, wrongToken.statusCode());
        assertEquals(500, codeOf(wrongToken));
        assertEquals("The access token is wrong.", msgOf(wrongToken));

        // Missing fields, empty body and non-EXECUTOR group fail with HTTP 200 + code 500
        HttpResponse<String> missingField = post(ADMIN_PORT, "/api/registry", TOKEN,
                "{\"registryGroup\":\"EXECUTOR\",\"registryKey\":\"" + app + "\"}");
        assertEquals(200, missingField.statusCode());
        assertEquals(500, codeOf(missingField));
        assertEquals("Illegal Argument.", msgOf(missingField));
        HttpResponse<String> emptyBody = post(ADMIN_PORT, "/api/registry", TOKEN, "");
        assertEquals(200, emptyBody.statusCode());
        assertEquals(500, codeOf(emptyBody));
        HttpResponse<String> wrongGroup = post(ADMIN_PORT, "/api/registry", TOKEN,
                registryBody("ADMIN", app, address));
        assertEquals(200, wrongGroup.statusCode());
        assertEquals(500, codeOf(wrongGroup));
        assertEquals("Illegal Argument.", msgOf(wrongGroup));

        // Valid registration
        HttpResponse<String> registered = post(ADMIN_PORT, "/api/registry", TOKEN, body);
        assertEquals(200, registered.statusCode());
        assertEquals(200, codeOf(registered));
        assertEquals("Success", msgOf(registered));
        JsonNode executors = mapper.readTree(get(indexPort, "/api/xxl-job/executors").body());
        JsonNode entry = findExecutor(executors, app);
        assertNotNull(entry, executors.toString());
        assertEquals(address, entry.get("address").asString());
        assertTrue(entry.get("alive").asBoolean());
        assertTrue(entry.get("lastRegistryTime").asLong() > 0);
        assertTrue(entry.get("registeredAt").asLong() > 0);

        // registryRemove also validates token and fields
        HttpResponse<String> removeWrongToken = post(ADMIN_PORT, "/api/registryRemove", "nope", body);
        assertEquals(200, removeWrongToken.statusCode());
        assertEquals(500, codeOf(removeWrongToken));
        assertNotNull(findExecutor(mapper.readTree(get(indexPort, "/api/xxl-job/executors").body()), app));
        HttpResponse<String> removeMissing = post(ADMIN_PORT, "/api/registryRemove", TOKEN,
                "{\"registryGroup\":\"EXECUTOR\",\"registryKey\":\"" + app + "\"}");
        assertEquals(200, removeMissing.statusCode());
        assertEquals(500, codeOf(removeMissing));
        HttpResponse<String> removed = post(ADMIN_PORT, "/api/registryRemove", TOKEN, body);
        assertEquals(200, removed.statusCode());
        assertEquals(200, codeOf(removed));
        assertEquals(null, findExecutor(mapper.readTree(get(indexPort, "/api/xxl-job/executors").body()), app));

        // Heartbeat expiry: executor-timeout-seconds=3 in this context
        assertEquals(200, codeOf(post(ADMIN_PORT, "/api/registry", TOKEN, body)));
        assertNotNull(findExecutor(mapper.readTree(get(indexPort, "/api/xxl-job/executors").body()), app));
        long deadline = System.currentTimeMillis() + 8000L;
        JsonNode stillThere = findExecutor(mapper.readTree(get(indexPort, "/api/xxl-job/executors").body()), app);
        while (stillThere != null && System.currentTimeMillis() < deadline) {
            Thread.sleep(100);
            stillThere = findExecutor(mapper.readTree(get(indexPort, "/api/xxl-job/executors").body()), app);
        }
        assertEquals(null, stillThere, "stale executor must be excluded after executor-timeout-seconds");
    }

    @Test
    void triggerSendsProtocolFieldsHandlesCallbacksRejectionsFailuresAndLateResults() throws Exception {
        // Validation: appName / jobHandler are both required -> HTTP 400 JSON error
        HttpResponse<String> missingApp = post(indexPort, "/api/xxl-job/trigger", null,
                "{\"jobHandler\":\"demoHandler\"}");
        assertEquals(400, missingApp.statusCode());
        JsonNode missingAppError = mapper.readTree(missingApp.body());
        assertEquals("bad_request", missingAppError.get("error").asString());
        assertTrue(missingAppError.get("message").asString().contains("appName"));
        HttpResponse<String> missingHandler = post(indexPort, "/api/xxl-job/trigger", null,
                "{\"appName\":\"some-app\"}");
        assertEquals(400, missingHandler.statusCode());
        assertTrue(mapper.readTree(missingHandler.body()).get("message").asString().contains("jobHandler"));
        HttpResponse<String> badBody = post(indexPort, "/api/xxl-job/trigger", null, "{not-json");
        assertEquals(400, badBody.statusCode());

        // Unknown appName -> NO_EXECUTOR record (HTTP 200), immediately queryable
        String ghostApp = uniqueApp("ghost");
        HttpResponse<String> ghostResponse = trigger(ghostApp, "demoHandler", "p", 500);
        assertEquals(200, ghostResponse.statusCode(), ghostResponse.body());
        JsonNode ghost = mapper.readTree(ghostResponse.body());
        assertEquals("NO_EXECUTOR", ghost.get("status").asString());
        assertTrue(ghost.get("message").asString().contains(ghostApp));
        assertTrue(ghost.get("executorAddress").isNull());
        assertTrue(ghost.get("id").asLong() > 0);
        assertEquals(ghost.get("id").asLong(), ghost.get("logId").asLong());
        JsonNode ghostFetched = mapper.readTree(
                get(indexPort, "/api/xxl-job/records/" + ghost.get("id").asLong()).body());
        assertEquals("NO_EXECUTOR", ghostFetched.get("status").asString());

        String app = uniqueApp("fake");
        try (FakeExecutor executor = new FakeExecutor()) {
            assertEquals(200, codeOf(post(ADMIN_PORT, "/api/registry", TOKEN,
                    registryBody("EXECUTOR", app, executor.address()))));

            // Trigger with alias executorHandler, waitMs=0 -> asynchronous RUNNING
            HttpResponse<String> acceptedResponse = post(indexPort, "/api/xxl-job/trigger", null,
                    "{\"appName\":\"" + app + "\",\"executorHandler\":\"demoHandler\","
                            + "\"executorParams\":\"p=1\",\"waitMs\":0}");
            assertEquals(200, acceptedResponse.statusCode(), acceptedResponse.body());
            JsonNode accepted = mapper.readTree(acceptedResponse.body());
            assertEquals("RUNNING", accepted.get("status").asString(), acceptedResponse.body());
            assertEquals(executor.address(), accepted.get("executorAddress").asString());
            assertEquals("demoHandler", accepted.get("jobHandler").asString());
            assertEquals("p=1", accepted.get("executorParams").asString());
            long logId = accepted.get("logId").asLong();

            // Executor received the exact 3.4.2 TriggerRequest fields and access token
            JsonNode sent = mapper.readTree(executor.lastRunBody.get());
            assertTrue(sent.get("jobId").asInt() > 0, sent.toString());
            assertEquals("demoHandler", sent.get("executorHandler").asString());
            assertEquals("p=1", sent.get("executorParams").asString());
            assertEquals("SERIAL_EXECUTION", sent.get("executorBlockStrategy").asString());
            assertEquals(0, sent.get("executorTimeout").asInt());
            assertEquals(logId, sent.get("logId").asLong());
            assertTrue(sent.get("logDateTime").asLong() > 0);
            assertEquals("BEAN", sent.get("glueType").asString());
            assertEquals("", sent.get("glueSource").asString());
            assertEquals(0L, sent.get("glueUpdatetime").asLong());
            assertEquals(0, sent.get("broadcastIndex").asInt());
            assertEquals(1, sent.get("broadcastTotal").asInt());
            assertEquals(TOKEN, executor.lastToken.get());
            assertTrue(executor.lastContentType.get().startsWith("application/json"));

            // Callback updates the record; duplicate callbacks are ignored
            HttpResponse<String> callback = post(ADMIN_PORT, "/api/callback", TOKEN,
                    "[{\"logId\":" + logId + ",\"logDateTim\":" + accepted.get("createdAt").asLong()
                            + ",\"handleCode\":200,\"handleMsg\":\"done:p=1\"}]");
            assertEquals(200, callback.statusCode());
            assertEquals(200, codeOf(callback));
            JsonNode afterCallback = mapper.readTree(
                    get(indexPort, "/api/xxl-job/records/" + logId).body());
            assertEquals("SUCCESS", afterCallback.get("status").asString());
            assertEquals("done:p=1", afterCallback.get("result").asString());
            assertEquals(200, afterCallback.get("handleCode").asInt());
            assertFalse(afterCallback.get("callbackAt").isNull());
            // duplicate 500 callback must not overwrite the first result
            assertEquals(200, codeOf(post(ADMIN_PORT, "/api/callback", TOKEN,
                    "[{\"logId\":" + logId + ",\"logDateTim\":1,\"handleCode\":500,\"handleMsg\":\"dup\"}]")));
            JsonNode afterDuplicate = mapper.readTree(
                    get(indexPort, "/api/xxl-job/records/" + logId).body());
            assertEquals("SUCCESS", afterDuplicate.get("status").asString());
            assertEquals("done:p=1", afterDuplicate.get("result").asString());

            // Callback protocol validation: wrong token / malformed body / non-array
            HttpResponse<String> callbackWrongToken = post(ADMIN_PORT, "/api/callback", "bad", "[]");
            assertEquals(200, callbackWrongToken.statusCode());
            assertEquals(500, codeOf(callbackWrongToken));
            assertEquals("The access token is wrong.", msgOf(callbackWrongToken));
            HttpResponse<String> callbackBadBody = post(ADMIN_PORT, "/api/callback", TOKEN, "{}");
            assertEquals(200, callbackBadBody.statusCode());
            assertEquals(500, codeOf(callbackBadBody));
            // unknown logId is accepted (official admin returns success and drops it)
            assertEquals(200, codeOf(post(ADMIN_PORT, "/api/callback", TOKEN,
                    "[{\"logId\":123,\"logDateTim\":1,\"handleCode\":200,\"handleMsg\":\"x\"}]")));

            // Executor Response code != 200 -> REJECTED with executor msg
            executor.responseBody.set("{\"code\":500,\"msg\":\"job handler [missing] not found.\"}");
            HttpResponse<String> rejectedResponse = trigger(app, "missingHandler", "x", 500);
            JsonNode rejected = mapper.readTree(rejectedResponse.body());
            assertEquals("REJECTED", rejected.get("status").asString(), rejectedResponse.body());
            assertTrue(rejected.get("message").asString().contains("job handler [missing] not found."));
            JsonNode rejectedFetched = mapper.readTree(
                    get(indexPort, "/api/xxl-job/records/" + rejected.get("id").asLong()).body());
            assertEquals("REJECTED", rejectedFetched.get("status").asString());

            // waitMs body clamp (negative -> 0) returns immediately in asynchronous mode
            executor.responseBody.set("{\"code\":200,\"msg\":\"Success\"}");
            long startedAt = System.currentTimeMillis();
            HttpResponse<String> negativeWait = trigger(app, "demoHandler", "neg", -5);
            JsonNode neg = mapper.readTree(negativeWait.body());
            assertEquals("RUNNING", neg.get("status").asString(), negativeWait.body());
            assertTrue(System.currentTimeMillis() - startedAt < 1500L, "negative waitMs must clamp to 0");

            // Callback handleCode 502 maps to TIMEOUT
            long timeoutLogId = neg.get("logId").asLong();
            assertEquals(200, codeOf(post(ADMIN_PORT, "/api/callback", TOKEN,
                    "[{\"logId\":" + timeoutLogId + ",\"logDateTim\":1,\"handleCode\":502,"
                            + "\"handleMsg\":\"executor timeout\"}]")));
            JsonNode timeoutRecord = mapper.readTree(
                    get(indexPort, "/api/xxl-job/records/" + timeoutLogId).body());
            assertEquals("TIMEOUT", timeoutRecord.get("status").asString());
            assertEquals(502, timeoutRecord.get("handleCode").asInt());
            assertEquals("executor timeout", timeoutRecord.get("result").asString());

            // Sync wait expires -> TIMEOUT; late callback still updates to final result
            HttpResponse<String> timedOutResponse = trigger(app, "demoHandler", "slow", 250);
            JsonNode timedOut = mapper.readTree(timedOutResponse.body());
            assertEquals("TIMEOUT", timedOut.get("status").asString(), timedOutResponse.body());
            long timedOutId = timedOut.get("id").asLong();
            assertEquals(200, codeOf(post(ADMIN_PORT, "/api/callback", TOKEN,
                    "[{\"logId\":" + timedOutId + ",\"logDateTim\":1,\"handleCode\":200,"
                            + "\"handleMsg\":\"late result\"}]")));
            JsonNode lateUpdated = mapper.readTree(
                    get(indexPort, "/api/xxl-job/records/" + timedOutId).body());
            assertEquals("SUCCESS", lateUpdated.get("status").asString());
            assertEquals("late result", lateUpdated.get("result").asString());
            assertTrue(lateUpdated.get("message").asString().contains("after wait timeout"));
        }

        // Unreachable executor address -> FAILED with transport detail
        int deadPort = TestPorts.allocate(1)[0];
        String deadApp = uniqueApp("dead");
        assertEquals(200, codeOf(post(ADMIN_PORT, "/api/registry", TOKEN,
                registryBody("EXECUTOR", deadApp, "http://127.0.0.1:" + deadPort + "/"))));
        HttpResponse<String> failedResponse = trigger(deadApp, "demoHandler", "x", 1000);
        JsonNode failed = mapper.readTree(failedResponse.body());
        assertEquals("FAILED", failed.get("status").asString(), failedResponse.body());
        assertTrue(failed.get("message").asString().contains("Failed to call executor"), failed.toString());
        assertEquals("FAILED", mapper.readTree(
                get(indexPort, "/api/xxl-job/records/" + failed.get("id").asLong()).body())
                .get("status").asString());
    }

    @Test
    void recordsAreNewestFirstCappedAndQueryable() throws Exception {
        List<Long> ids = new ArrayList<>();
        String app = uniqueApp("cap");
        for (int i = 0; i < 4; i++) {
            JsonNode record = mapper.readTree(trigger(app, "capHandler", "p" + i, 0).body());
            ids.add(record.get("id").asLong());
        }
        // max-records=3 in this context: oldest of the four is evicted
        JsonNode records = mapper.readTree(get(indexPort, "/api/xxl-job/records?limit=50").body());
        assertEquals(3, records.size(), records.toString());
        assertEquals(ids.get(3).longValue(), records.get(0).get("id").asLong());
        assertEquals(ids.get(2).longValue(), records.get(1).get("id").asLong());
        assertEquals(ids.get(1).longValue(), records.get(2).get("id").asLong());

        JsonNode limited = mapper.readTree(get(indexPort, "/api/xxl-job/records?limit=2").body());
        assertEquals(2, limited.size());
        assertEquals(ids.get(3).longValue(), limited.get(0).get("id").asLong());
        assertEquals(ids.get(2).longValue(), limited.get(1).get("id").asLong());
        assertEquals(0, mapper.readTree(get(indexPort, "/api/xxl-job/records?limit=0").body()).size());

        HttpResponse<String> evicted = get(indexPort, "/api/xxl-job/records/" + ids.get(0));
        assertEquals(404, evicted.statusCode());
        assertEquals("not_found", mapper.readTree(evicted.body()).get("error").asString());
        HttpResponse<String> newest = get(indexPort, "/api/xxl-job/records/" + ids.get(3));
        assertEquals(200, newest.statusCode());
        JsonNode newestRecord = mapper.readTree(newest.body());
        assertEquals("capHandler", newestRecord.get("jobHandler").asString());
        assertEquals("p3", newestRecord.get("executorParams").asString());
        assertEquals("NO_EXECUTOR", newestRecord.get("status").asString());
        // all required fields exist
        for (String field : List.of("id", "appName", "jobHandler", "executorParams", "executorAddress",
                "logId", "status", "message", "result", "createdAt", "updatedAt")) {
            assertTrue(newestRecord.has(field), "record must expose " + field);
        }
        assertEquals(404, get(indexPort, "/api/xxl-job/records/999999999").statusCode());
    }

    @Test
    void managementApisPagesAndDataPlaneRoutesArePortIsolated() throws Exception {
        // Management API and page are served on the index port only
        assertEquals(200, get(indexPort, "/api/xxl-job/executors").statusCode());
        assertEquals(200, get(indexPort, "/api/xxl-job/records").statusCode());
        HttpResponse<String> adminRecords = get(ADMIN_PORT, "/api/xxl-job/records");
        assertEquals(404, adminRecords.statusCode());
        assertEquals("not_found", mapper.readTree(adminRecords.body()).get("error").asString());
        assertEquals(404, get(ADMIN_PORT, "/api/xxl-job/executors").statusCode());
        assertEquals(404, post(ADMIN_PORT, "/api/xxl-job/trigger", null,
                "{\"appName\":\"x\",\"jobHandler\":\"y\"}").statusCode());
        assertEquals(404, get(ADMIN_PORT, "/pages/xxl-job-3/index.html").statusCode());

        HttpResponse<String> page = get(indexPort, "/pages/xxl-job-3/index.html");
        assertEquals(200, page.statusCode());
        String html = page.body();
        assertTrue(html.contains("XXL-JOB 调度中心"), html);
        assertTrue(html.contains("触发一次"));
        assertTrue(html.contains("var API = '/api/xxl-job'"));
        assertTrue(html.contains("API + '/trigger'"));
        assertTrue(html.contains("API + '/records?limit=50'"));

        // Data-plane routes only answer on the admin data port
        String app = uniqueApp("ports");
        String body = registryBody("EXECUTOR", app, "http://127.0.0.1:19998/");
        HttpResponse<String> registryOnIndex = post(indexPort, "/api/registry", TOKEN, body);
        assertEquals(404, registryOnIndex.statusCode(), registryOnIndex.body());
        assertEquals("not_found", mapper.readTree(registryOnIndex.body()).get("error").asString());
        assertEquals(200, codeOf(post(ADMIN_PORT, "/api/registry", TOKEN, body)));
        assertNotNull(findExecutor(mapper.readTree(get(indexPort, "/api/xxl-job/executors").body()), app));
        assertEquals(200, codeOf(post(ADMIN_PORT, "/api/registryRemove", TOKEN, body)));
        assertEquals(200, codeOf(post(ADMIN_PORT, "/api/callback", TOKEN, "[]")));
    }

    @Test
    void presentationExposesAdminAddressExecutorSnippetsAndPage() throws Exception {
        HttpRequest overviewRequest = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + indexPort + "/api/overview"))
                .header("X-Forwarded-Host", "192.168.9.9").timeout(Duration.ofSeconds(5)).GET().build();
        HttpResponse<String> overviewResponse = http.send(overviewRequest, HttpResponse.BodyHandlers.ofString());
        assertEquals(200, overviewResponse.statusCode());
        JsonNode overview = mapper.readTree(overviewResponse.body());
        JsonNode plugin = null;
        for (JsonNode candidate : overview.get("plugins")) {
            if ("xxl-job-3".equals(candidate.get("id").asString())) {
                plugin = candidate;
            }
        }
        assertNotNull(plugin, overview.toString());
        assertEquals("admin", plugin.get("modes").get(0).get("id").asString());
        String expectedAdmin = "http://192.168.9.9:" + ADMIN_PORT;
        String adminValue = null;
        boolean registryEndpoint = false;
        for (JsonNode endpoint : plugin.get("modes").get(0).get("endpoints")) {
            if ("xxl.job.admin.addresses".equals(endpoint.get("label").asString())) {
                adminValue = endpoint.get("value").asString();
            }
            if ((expectedAdmin + "/api/registry").equals(endpoint.get("value").asString())) {
                registryEndpoint = true;
            }
        }
        assertEquals(expectedAdmin, adminValue);
        assertTrue(registryEndpoint);
        assertTrue(plugin.get("modes").get(0).get("snippets").size() >= 1);
        assertEquals(1, plugin.get("pages").size());
        assertEquals("/pages/xxl-job-3/index.html", plugin.get("pages").get(0).get("path").asString());
        assertTrue(plugin.get("limitations").size() > 0);
        assertTrue(plugin.get("unsupported").size() > 0);
        assertEquals("admin", plugin.get("nodes").get(0).get("role").asString());
        assertEquals(ADMIN_PORT, plugin.get("nodes").get(0).get("port").asInt());

        HttpResponse<String> llms = http.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + indexPort + "/llms.txt"))
                .header("X-Forwarded-Host", "192.168.9.9").timeout(Duration.ofSeconds(5)).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, llms.statusCode());
        assertTrue(llms.body().contains(expectedAdmin));
        assertTrue(llms.body().contains("xxl-job-3"));
    }

    @Test
    void recordsSupportStatusFilterCleanupAndAiDocs() throws Exception {
        HttpResponse<String> clearAll = delete(indexPort, "/api/xxl-job/records");
        assertEquals(200, clearAll.statusCode(), clearAll.body());
        assertTrue(mapper.readTree(clearAll.body()).has("deleted"));

        String firstApp = uniqueApp("status-a");
        HttpResponse<String> first = trigger(firstApp, "demoJobHandler", "p1", 0);
        assertEquals(200, first.statusCode());
        assertEquals("NO_EXECUTOR", mapper.readTree(first.body()).get("status").asString());
        String secondApp = uniqueApp("status-b");
        HttpResponse<String> second = trigger(secondApp, "demoJobHandler", "p2", 0);
        assertEquals(200, second.statusCode());
        assertEquals("NO_EXECUTOR", mapper.readTree(second.body()).get("status").asString());

        JsonNode filtered = mapper.readTree(
                get(indexPort, "/api/xxl-job/records?limit=50&status=NO_EXECUTOR").body());
        assertEquals(2, filtered.size(), filtered.toString());
        assertEquals(secondApp, filtered.get(0).get("appName").asString());
        assertEquals(firstApp, filtered.get(1).get("appName").asString());
        assertEquals(1, mapper.readTree(
                get(indexPort, "/api/xxl-job/records?limit=1&status=no_executor").body()).size());
        assertEquals(0, mapper.readTree(
                get(indexPort, "/api/xxl-job/records?status=SUCCESS").body()).size());
        HttpResponse<String> unknown = get(indexPort, "/api/xxl-job/records?status=DONE");
        assertEquals(400, unknown.statusCode());
        assertEquals("bad_request", mapper.readTree(unknown.body()).get("error").asString());

        HttpResponse<String> clearFiltered = delete(indexPort, "/api/xxl-job/records?status=NO_EXECUTOR");
        assertEquals(200, clearFiltered.statusCode(), clearFiltered.body());
        assertEquals(2, mapper.readTree(clearFiltered.body()).get("deleted").asInt());
        assertEquals(0, mapper.readTree(get(indexPort, "/api/xxl-job/records").body()).size());
        assertEquals(400, delete(indexPort, "/api/xxl-job/records?status=DONE").statusCode());

        trigger(uniqueApp("status-c"), "demoJobHandler", "p3", 0);
        HttpResponse<String> clearOne = delete(indexPort, "/api/xxl-job/records");
        assertEquals(1, mapper.readTree(clearOne.body()).get("deleted").asInt());
        assertEquals(0, mapper.readTree(get(indexPort, "/api/xxl-job/records").body()).size());

        JsonNode manifest = mapper.readTree(get(indexPort, "/api/manifest").body());
        boolean executorsApi = false;
        boolean triggerApi = false;
        boolean recordsApi = false;
        boolean recordApi = false;
        boolean deleteApi = false;
        for (JsonNode api : manifest.get("managementApis")) {
            if (!"xxl-job-3".equals(api.get("pluginId").asString())) {
                continue;
            }
            String method = api.get("method").asString();
            String path = api.get("path").asString();
            if ("GET".equals(method) && "/api/xxl-job/executors".equals(path)) {
                executorsApi = true;
            }
            if ("POST".equals(method) && "/api/xxl-job/trigger".equals(path)) {
                triggerApi = true;
            }
            if ("GET".equals(method) && "/api/xxl-job/records".equals(path)) {
                recordsApi = true;
            }
            if ("GET".equals(method) && "/api/xxl-job/records/{id}".equals(path)) {
                recordApi = true;
            }
            if ("DELETE".equals(method) && "/api/xxl-job/records".equals(path)) {
                deleteApi = true;
            }
        }
        assertTrue(executorsApi && triggerApi && recordsApi && recordApi && deleteApi,
                manifest.get("managementApis").toString());
        assertTrue(manifest.get("managementExamples").get("xxl-job-3").size() >= 3);
        assertFalse(manifest.get("managementExamples").toString().contains("{{indexUrl}}"));
        JsonNode openapi = mapper.readTree(get(indexPort, "/api/openapi.json").body());
        assertEquals("3.0.3", openapi.get("openapi").asString());
        assertTrue(openapi.get("paths").get("/api/xxl-job/records").has("get"));
        assertTrue(openapi.get("paths").get("/api/xxl-job/records").has("delete"));
        assertTrue(openapi.get("paths").get("/api/xxl-job/trigger").has("post"));

        HttpResponse<String> llms = get(indexPort, "/llms.txt");
        String text = llms.body();
        assertTrue(text.contains("indexUrl: http://127.0.0.1:" + indexPort), text);
        assertTrue(text.contains("## 管理 API"));
        assertTrue(text.contains("DELETE /api/xxl-job/records"));
        assertTrue(text.contains("curl -sS -X DELETE"));
        assertTrue(text.contains("status=SUCCESS"));
        assertTrue(text.contains("/api/openapi.json"));
        assertFalse(text.contains("{{indexUrl}}"));
    }

    // ------------------------------------------------------------------ helpers

    private static String uniqueApp(String prefix) {
        return prefix + "-" + Long.toString(System.nanoTime(), 36);
    }

    private static String registryBody(String group, String appName, String address) {
        return "{\"registryGroup\":\"" + group + "\",\"registryKey\":\"" + appName
                + "\",\"registryValue\":\"" + address + "\"}";
    }

    private HttpResponse<String> trigger(String appName, String jobHandler, String params, long waitMs)
            throws Exception {
        return post(indexPort, "/api/xxl-job/trigger", null,
                "{\"appName\":\"" + appName + "\",\"jobHandler\":\"" + jobHandler
                        + "\",\"executorParams\":\"" + params + "\",\"waitMs\":" + waitMs + "}");
    }

    private int codeOf(HttpResponse<String> response) throws Exception {
        return mapper.readTree(response.body()).get("code").asInt();
    }

    private String msgOf(HttpResponse<String> response) throws Exception {
        return mapper.readTree(response.body()).get("msg").asString();
    }

    private static JsonNode findExecutor(JsonNode executors, String appName) {
        if (executors == null) {
            return null;
        }
        for (JsonNode executor : executors) {
            if (appName.equals(executor.get("appName").asString())) {
                return executor;
            }
        }
        return null;
    }

    private HttpResponse<String> get(int port, String path) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
                .timeout(Duration.ofSeconds(5)).GET().build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> delete(int port, String path) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
                .timeout(Duration.ofSeconds(5)).DELETE().build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> post(int port, String path, String token, String body) throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
                .timeout(Duration.ofSeconds(15))
                .header("Content-Type", "application/json")
                .header("Accept", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8));
        if (token != null) {
            builder.header("XXL-JOB-ACCESS-TOKEN", token);
        }
        return http.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    /**
     * Minimal stand-in for an executor's {@code /run} endpoint.
     */
    private static final class FakeExecutor implements AutoCloseable {

        private final HttpServer server;
        private final AtomicReference<String> lastRunBody = new AtomicReference<>();
        private final AtomicReference<String> lastToken = new AtomicReference<>();
        private final AtomicReference<String> lastContentType = new AtomicReference<>();
        private final AtomicReference<String> responseBody = new AtomicReference<>(
                "{\"code\":200,\"msg\":\"Success\"}");
        private final AtomicInteger httpStatus = new AtomicInteger(200);

        FakeExecutor() throws IOException {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/run", exchange -> {
                byte[] request = exchange.getRequestBody().readAllBytes();
                lastRunBody.set(new String(request, StandardCharsets.UTF_8));
                lastToken.set(exchange.getRequestHeaders().getFirst("XXL-JOB-ACCESS-TOKEN"));
                lastContentType.set(exchange.getRequestHeaders().getFirst("Content-Type"));
                byte[] response = responseBody.get().getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "text/html;charset=UTF-8");
                exchange.sendResponseHeaders(httpStatus.get(), response.length);
                try (OutputStream output = exchange.getResponseBody()) {
                    output.write(response);
                }
            });
            server.setExecutor(Executors.newSingleThreadExecutor(runnable -> {
                Thread thread = new Thread(runnable, "fake-xxl-executor");
                thread.setDaemon(true);
                return thread;
            }));
            server.start();
        }

        String address() {
            return "http://127.0.0.1:" + server.getAddress().getPort() + "/";
        }

        @Override
        public void close() {
            server.stop(0);
        }
    }
}
