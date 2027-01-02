package io.mwone.plugins.xxljob;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * Manual trigger engine: picks the first alive executor for the requested appName, posts
 * a 3.4.2 {@code TriggerRequest} to its {@code /run} endpoint and waits for the callback.
 */
public final class XxlJobTriggerService {

    public static final long MAX_WAIT_MS = 10_000L;
    private static final int MAX_MESSAGE_LENGTH = 300;

    private final XxlJobRegistry registry;
    private final XxlJobRecordStore store;
    private final XxlJobProperties properties;
    private final ObjectMapper mapper = new ObjectMapper();
    private final HttpClient httpClient;
    private final AtomicLong logIds = new AtomicLong(System.currentTimeMillis());

    public XxlJobTriggerService(XxlJobRegistry registry, XxlJobRecordStore store, XxlJobProperties properties) {
        this.registry = registry;
        this.store = store;
        this.properties = properties;
        long connectTimeoutMs = Math.max(1L, properties.getExecutorRequestTimeoutMs());
        this.httpClient = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofMillis(connectTimeoutMs))
                .followRedirects(HttpClient.Redirect.NEVER)
                .build();
    }

    /**
     * Triggers one execution and returns the record snapshot after waiting for a callback.
     *
     * @throws IllegalArgumentException when appName or jobHandler is blank
     */
    public Map<String, Object> trigger(String appName, String jobHandler, String executorParams,
            Long requestedWaitMs, Integer requestedJobId) {
        return trigger(appName, jobHandler, executorParams, requestedWaitMs, requestedJobId, null);
    }

    /**
     * Triggers one execution and returns the record snapshot after waiting for a callback.
     * When {@code executorAddress} is non-blank, only the alive executor registered for
     * {@code appName} at that address is selected.
     *
     * @throws IllegalArgumentException when appName or jobHandler is blank
     */
    public Map<String, Object> trigger(String appName, String jobHandler, String executorParams,
            Long requestedWaitMs, Integer requestedJobId, String executorAddress) {
        String app = requireText(appName, "appName");
        String handler = requireText(jobHandler, "jobHandler");
        String params = executorParams == null ? "" : executorParams;
        String targetAddress = executorAddress == null || executorAddress.isBlank()
                ? null : executorAddress.trim();
        long waitMs = requestedWaitMs == null ? properties.getWaitMs() : requestedWaitMs;
        waitMs = Math.max(0L, Math.min(MAX_WAIT_MS, waitMs));
        int jobId = requestedJobId != null && requestedJobId > 0
                ? requestedJobId
                : Math.max(1, handler.hashCode() & 0x7fffffff);

        long now = System.currentTimeMillis();
        long logId = logIds.incrementAndGet();
        XxlJobRecord record = new XxlJobRecord(logId, logId, app, handler, params, jobId, now);

        XxlJobRegistry.ExecutorEntry executor = targetAddress == null
                ? registry.firstAlive(app)
                : registry.findAlive(app, targetAddress);
        if (executor == null) {
            record.markNoExecutor(targetAddress == null
                    ? "No alive executor registered for appName '" + app + "'"
                    : "No alive executor registered for appName '" + app + "' at address '"
                            + targetAddress + "'");
            store.add(record);
            return record.snapshot();
        }

        record.markTriggering(executor.address());
        store.add(record);
        RunOutcome outcome = callRun(executor.address(), record, now);
        if (outcome.accepted()) {
            record.markAccepted(outcome.message());
        } else if (outcome.rejected()) {
            record.markRejected(outcome.message());
        } else {
            record.markFailed(outcome.message());
        }
        if (outcome.accepted() && waitMs > 0) {
            record.awaitCallback(waitMs);
        }
        return record.snapshot();
    }

    private RunOutcome callRun(String address, XxlJobRecord record, long logDateTime) {
        String base = address.trim();
        if (!base.startsWith("http://") && !base.startsWith("https://")) {
            base = "http://" + base;
        }
        while (base.endsWith("/")) {
            base = base.substring(0, base.length() - 1);
        }
        URI uri;
        try {
            uri = URI.create(base + "/run");
        } catch (IllegalArgumentException e) {
            return RunOutcome.failed("Invalid executor address '" + address + "': " + e.getMessage());
        }

        Map<String, Object> trigger = new LinkedHashMap<>();
        trigger.put("jobId", record.jobId());
        trigger.put("executorHandler", record.jobHandler());
        trigger.put("executorParams", record.executorParams());
        trigger.put("executorBlockStrategy", "SERIAL_EXECUTION");
        trigger.put("executorTimeout", 0);
        trigger.put("logId", record.logId());
        trigger.put("logDateTime", logDateTime);
        trigger.put("glueType", "BEAN");
        trigger.put("glueSource", "");
        trigger.put("glueUpdatetime", 0L);
        trigger.put("broadcastIndex", 0);
        trigger.put("broadcastTotal", 1);

        String payload;
        try {
            payload = mapper.writeValueAsString(trigger);
        } catch (Exception e) {
            return RunOutcome.failed("Cannot serialize TriggerRequest: " + e.getMessage());
        }

        HttpRequest.Builder request = HttpRequest.newBuilder(uri)
                .timeout(Duration.ofMillis(Math.max(1L, properties.getExecutorRequestTimeoutMs())))
                .header("Content-Type", "application/json")
                .header("Accept", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(payload, StandardCharsets.UTF_8));
        String token = properties.getAccessToken();
        if (token != null && !token.isBlank()) {
            request.header("XXL-JOB-ACCESS-TOKEN", token);
        }

        HttpResponse<String> response;
        try {
            response = httpClient.send(request.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return RunOutcome.failed("Interrupted while calling " + uri);
        } catch (Exception e) {
            String detail = e.getMessage();
            return RunOutcome.failed("Failed to call executor " + uri + ": " + e.getClass().getSimpleName()
                    + (detail == null || detail.isBlank() ? "" : " (" + abbreviate(detail) + ")"));
        }

        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            return RunOutcome.failed("Executor " + uri + " returned HTTP " + response.statusCode()
                    + (response.body() == null || response.body().isBlank() ? ""
                            : ": " + abbreviate(response.body())));
        }

        JsonNode root;
        try {
            root = mapper.readTree(response.body());
        } catch (Exception e) {
            return RunOutcome.failed("Invalid JSON response from executor " + uri + ": " + abbreviate(response.body()));
        }
        if (root == null || !root.isObject()) {
            return RunOutcome.failed("Invalid response from executor " + uri + ": expected a JSON object");
        }
        int code = intField(root, "code", -1);
        String msg = textField(root, "msg");
        if (code == 200) {
            return RunOutcome.accepted(msg == null || msg.isBlank()
                    ? "accepted by executor at " + address
                    : "accepted by executor at " + address + ": " + abbreviate(msg));
        }
        return RunOutcome.rejected("Executor rejected trigger (code=" + code + ")"
                + (msg == null || msg.isBlank() ? "" : ": " + abbreviate(msg)));
    }

    private static String requireText(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(field + " is required");
        }
        return value.trim();
    }

    private static int intField(JsonNode root, String field, int defaultValue) {
        JsonNode node = root.get(field);
        if (node == null || node.isNull()) {
            return defaultValue;
        }
        if (node.isNumber()) {
            return node.asInt();
        }
        if (node.isTextual()) {
            try {
                return Integer.parseInt(node.asString().trim());
            } catch (NumberFormatException e) {
                return defaultValue;
            }
        }
        return defaultValue;
    }

    private static String textField(JsonNode root, String field) {
        JsonNode node = root.get(field);
        if (node == null || node.isNull() || node.isMissingNode()) {
            return null;
        }
        return node.isTextual() ? node.asString() : node.toString();
    }

    private static String abbreviate(String value) {
        if (value == null) {
            return "";
        }
        String oneLine = Pattern.compile("\\s+").matcher(value).replaceAll(" ").trim();
        return oneLine.length() <= MAX_MESSAGE_LENGTH ? oneLine : oneLine.substring(0, MAX_MESSAGE_LENGTH) + "...";
    }

    private record RunOutcome(boolean accepted, boolean rejected, String message) {

        static RunOutcome accepted(String message) {
            return new RunOutcome(true, false, message);
        }

        static RunOutcome rejected(String message) {
            return new RunOutcome(false, true, message);
        }

        static RunOutcome failed(String message) {
            return new RunOutcome(false, false, message);
        }
    }
}
