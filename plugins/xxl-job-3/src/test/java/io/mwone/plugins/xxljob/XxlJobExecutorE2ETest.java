package io.mwone.plugins.xxljob;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.xxl.job.core.context.XxlJobHelper;
import com.xxl.job.core.executor.impl.XxlJobSimpleExecutor;
import com.xxl.job.core.handler.annotation.XxlJob;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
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
 * End-to-end regression with the official {@code com.xuxueli:xxl-job-core:3.4.2} executor
 * ({@link XxlJobSimpleExecutor} + {@code @XxlJob} methods): registration, manual trigger,
 * callback success/failure, late callback after wait timeout, shutdown removal and token rejection.
 */
@SpringBootTest(classes = XxlJobTestApplication.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class XxlJobExecutorE2ETest {

    private static final int ADMIN_PORT;
    private static final Path LOG_DIR = Path.of(System.getProperty("java.io.tmpdir"), "mw-in-one-xxl-job-test-logs");

    static {
        ADMIN_PORT = TestPorts.allocate(1)[0];
    }

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("server.port", () -> "0");
        registry.add("sim.plugins.xxl-job-3.port", () -> String.valueOf(ADMIN_PORT));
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
    void officialExecutorRegistersTriggersSuccessAndFailAndIsRemovedOnShutdown() throws Exception {
        String app = uniqueApp("e2e");
        int executorPort = TestPorts.allocate(1)[0];
        DemoHandlers handlers = new DemoHandlers();
        XxlJobSimpleExecutor executor = null;
        try {
            executor = startExecutor(app, "default_token", executorPort, handlers);
            waitForExecutor(app, true, 10_000L);

            JsonNode registered = findExecutor(app);
            assertNotNull(registered);
            assertEquals("http://127.0.0.1:" + executorPort + "/", registered.get("address").asString());
            assertTrue(registered.get("alive").asBoolean());
            assertTrue(registered.get("lastRegistryTime").asLong() > 0);

            // Success path: official executor receives the parameter and reports handleSuccess
            HttpResponse<String> successResponse = trigger(app, "demoJobHandler", "hello-param", 8000L);
            assertEquals(200, successResponse.statusCode(), successResponse.body());
            JsonNode success = mapper.readTree(successResponse.body());
            assertEquals("SUCCESS", success.get("status").asString(), successResponse.body());
            assertEquals("ok:hello-param", success.get("result").asString(), successResponse.body());
            assertEquals(200, success.get("handleCode").asInt());
            assertEquals("hello-param", handlers.demoParam.get());
            long successId = success.get("id").asLong();
            assertTrue(success.get("executorAddress").asString().startsWith("http://127.0.0.1:" + executorPort));
            JsonNode fetchedSuccess = mapper.readTree(
                    get(indexPort, "/api/xxl-job/records/" + successId).body());
            assertEquals("SUCCESS", fetchedSuccess.get("status").asString());
            assertEquals("ok:hello-param", fetchedSuccess.get("result").asString());

            // Failure path: handleFail -> callback handleCode 500 -> FAILED
            HttpResponse<String> failResponse = trigger(app, "failJobHandler", "bad-param", 8000L);
            assertEquals(200, failResponse.statusCode(), failResponse.body());
            JsonNode fail = mapper.readTree(failResponse.body());
            assertEquals("FAILED", fail.get("status").asString(), failResponse.body());
            assertEquals("failed:bad-param", fail.get("result").asString(), failResponse.body());
            assertEquals(500, fail.get("handleCode").asInt());
            assertEquals("bad-param", handlers.failParam.get());
            assertFalse(fail.get("id").asLong() == successId);

            // Unknown appName -> NO_EXECUTOR
            String unknownApp = uniqueApp("unknown");
            JsonNode noExecutor = mapper.readTree(trigger(unknownApp, "demoJobHandler", "x", 500L).body());
            assertEquals("NO_EXECUTOR", noExecutor.get("status").asString());
            assertTrue(noExecutor.get("message").asString().contains(unknownApp));

            // Records listing contains both completed runs (newest first)
            JsonNode records = mapper.readTree(get(indexPort, "/api/xxl-job/records?limit=50").body());
            assertTrue(records.size() >= 2, records.toString());

            // Shutdown sends /api/registryRemove; executor no longer alive
            executor.destroy();
            executor = null;
            waitForExecutor(app, false, 5_000L);
            assertEquals("NO_EXECUTOR",
                    mapper.readTree(trigger(app, "demoJobHandler", "after-stop", 500L).body())
                            .get("status").asString());
        } finally {
            destroyQuietly(executor);
        }
    }

    @Test
    void officialExecutorLateCallbackAfterWaitTimeoutUpdatesRecordToFinalResult() throws Exception {
        String app = uniqueApp("slow");
        int executorPort = TestPorts.allocate(1)[0];
        DemoHandlers handlers = new DemoHandlers();
        XxlJobSimpleExecutor executor = null;
        try {
            executor = startExecutor(app, "default_token", executorPort, handlers);
            waitForExecutor(app, true, 10_000L);

            HttpResponse<String> response = trigger(app, "slowJobHandler", "slow-param", 400L);
            assertEquals(200, response.statusCode(), response.body());
            JsonNode record = mapper.readTree(response.body());
            assertEquals("TIMEOUT", record.get("status").asString(), response.body());
            long id = record.get("id").asLong();

            JsonNode latest = record;
            long deadline = System.currentTimeMillis() + 10_000L;
            while (System.currentTimeMillis() < deadline && !"SUCCESS".equals(latest.get("status").asString())) {
                Thread.sleep(100);
                HttpResponse<String> fetched = get(indexPort, "/api/xxl-job/records/" + id);
                assertEquals(200, fetched.statusCode());
                latest = mapper.readTree(fetched.body());
            }
            assertEquals("SUCCESS", latest.get("status").asString(), latest.toString());
            assertEquals("late:slow-param", latest.get("result").asString());
            assertTrue(latest.get("message").asString().contains("after wait timeout"), latest.toString());
            assertEquals("slow-param", handlers.slowParam.get());
        } finally {
            destroyQuietly(executor);
        }
    }

    @Test
    void wrongAccessTokenIsRejectedByAdminAndExecutorNeverBecomesAlive() throws Exception {
        String app = uniqueApp("badtoken");
        int executorPort = TestPorts.allocate(1)[0];
        XxlJobSimpleExecutor executor = null;
        try {
            executor = startExecutor(app, "wrong-token", executorPort, new DemoHandlers());
            // The registry thread runs immediately; give the rejected registration time to happen.
            Thread.sleep(1500L);
            assertFalse(executorListed(app), "executor with a wrong access token must not be registered");
        } finally {
            destroyQuietly(executor);
        }
    }

    // ------------------------------------------------------------------ helpers

    private XxlJobSimpleExecutor startExecutor(String appName, String accessToken, int port, Object handlers)
            throws Exception {
        Files.createDirectories(LOG_DIR);
        XxlJobSimpleExecutor executor = new XxlJobSimpleExecutor();
        executor.setAdminAddresses("http://127.0.0.1:" + ADMIN_PORT);
        executor.setAccessToken(accessToken);
        executor.setTimeout(3);
        executor.setEnabled(true);
        executor.setAppname(appName);
        executor.setIp("127.0.0.1");
        executor.setPort(port);
        executor.setLogPath(LOG_DIR.toString());
        executor.setLogRetentionDays(1);
        executor.setXxlJobBeanList(List.of(handlers));
        executor.start();
        return executor;
    }

    private static void destroyQuietly(XxlJobSimpleExecutor executor) {
        if (executor != null) {
            try {
                executor.destroy();
            } catch (RuntimeException ignored) {
                // best effort cleanup
            }
        }
    }

    private void waitForExecutor(String appName, boolean present, long timeoutMs) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (executorListed(appName) == present) {
                return;
            }
            Thread.sleep(100L);
        }
        assertEquals(present, executorListed(appName),
                "executor '" + appName + "' registered=" + present + " within timeout");
    }

    private boolean executorListed(String appName) throws Exception {
        return findExecutor(appName) != null;
    }

    private JsonNode findExecutor(String appName) throws Exception {
        HttpResponse<String> response = get(indexPort, "/api/xxl-job/executors");
        assertEquals(200, response.statusCode(), response.body());
        JsonNode executors = mapper.readTree(response.body());
        for (JsonNode executor : executors) {
            if (appName.equals(executor.get("appName").asString())) {
                return executor;
            }
        }
        return null;
    }

    private HttpResponse<String> trigger(String appName, String jobHandler, String params, long waitMs)
            throws Exception {
        String body = "{\"appName\":\"" + appName + "\",\"jobHandler\":\"" + jobHandler
                + "\",\"executorParams\":\"" + params + "\",\"waitMs\":" + waitMs + "}";
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + indexPort + "/api/xxl-job/trigger"))
                .timeout(Duration.ofSeconds(20))
                .header("Content-Type", "application/json")
                .header("Accept", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8)).build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> get(int port, String path) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
                .timeout(Duration.ofSeconds(5)).GET().build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private static String uniqueApp(String prefix) {
        return prefix + "-" + Long.toString(System.nanoTime(), 36);
    }

    /**
     * Handlers exposed to the official executor through {@code @XxlJob} methods.
     */
    static final class DemoHandlers {

        private final AtomicReference<String> demoParam = new AtomicReference<>();
        private final AtomicReference<String> failParam = new AtomicReference<>();
        private final AtomicReference<String> slowParam = new AtomicReference<>();

        @XxlJob("demoJobHandler")
        public void demoJobHandler() {
            String param = XxlJobHelper.getJobParam();
            demoParam.set(param);
            XxlJobHelper.handleSuccess("ok:" + param);
        }

        @XxlJob("failJobHandler")
        public void failJobHandler() {
            String param = XxlJobHelper.getJobParam();
            failParam.set(param);
            XxlJobHelper.handleFail("failed:" + param);
        }

        @XxlJob("slowJobHandler")
        public void slowJobHandler() throws InterruptedException {
            String param = XxlJobHelper.getJobParam();
            slowParam.set(param);
            TimeUnit.MILLISECONDS.sleep(1500L);
            XxlJobHelper.handleSuccess("late:" + param);
        }
    }
}
