package io.mwone.plugins.xxljob;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * One manual trigger attempt and its execution lifecycle.
 *
 * <p>State transitions:
 * <ul>
 *   <li>no alive executor: {@code NO_EXECUTOR}</li>
 *   <li>accepted by {@code /run}: {@code RUNNING}</li>
 *   <li>{@code /run} returned a non-success Response: {@code REJECTED}</li>
 *   <li>{@code /run} transport/HTTP/parse error: {@code FAILED}</li>
 *   <li>callback: {@code 200 -> SUCCESS}, {@code 500 -> FAILED}, {@code 502 -> TIMEOUT}</li>
 *   <li>no callback within waitMs: {@code TIMEOUT}; a later callback still replaces it
 *       with the final result</li>
 * </ul>
 */
public final class XxlJobRecord {

    public static final String RUNNING = "RUNNING";
    public static final String SUCCESS = "SUCCESS";
    public static final String FAILED = "FAILED";
    public static final String TIMEOUT = "TIMEOUT";
    public static final String NO_EXECUTOR = "NO_EXECUTOR";
    public static final String REJECTED = "REJECTED";
    public static final List<String> STATUSES =
            List.of(RUNNING, SUCCESS, FAILED, TIMEOUT, NO_EXECUTOR, REJECTED);

    private final long id;
    private final long logId;
    private final String appName;
    private final String jobHandler;
    private final String executorParams;
    private final int jobId;
    private final long createdAt;

    private volatile String executorAddress;
    private String status;
    private String message;
    private String result;
    private Integer handleCode;
    private Long callbackAt;
    private long updatedAt;
    private boolean callbackReceived;

    public XxlJobRecord(long id, long logId, String appName, String jobHandler, String executorParams,
            int jobId, long createdAt) {
        this.id = id;
        this.logId = logId;
        this.appName = appName;
        this.jobHandler = jobHandler;
        this.executorParams = executorParams;
        this.jobId = jobId;
        this.createdAt = createdAt;
        this.updatedAt = createdAt;
        this.status = RUNNING;
        this.message = "trigger queued";
    }

    public long id() {
        return id;
    }

    public long logId() {
        return logId;
    }

    public String appName() {
        return appName;
    }

    public String jobHandler() {
        return jobHandler;
    }

    public String executorParams() {
        return executorParams;
    }

    public int jobId() {
        return jobId;
    }

    public synchronized String status() {
        return status;
    }

    public long createdAt() {
        return createdAt;
    }

    public synchronized void markTriggering(String address) {
        this.executorAddress = address;
        this.status = RUNNING;
        this.message = "calling executor /run at " + address;
        this.updatedAt = System.currentTimeMillis();
    }

    public synchronized void markNoExecutor(String detail) {
        this.status = NO_EXECUTOR;
        this.message = detail;
        this.updatedAt = System.currentTimeMillis();
    }

    /**
     * Marks the executor's {@code /run} response as accepted. Keeps an already received
     * callback untouched.
     */
    public synchronized void markAccepted(String detail) {
        if (callbackReceived || !RUNNING.equals(status)) {
            return;
        }
        this.message = detail;
        this.updatedAt = System.currentTimeMillis();
    }

    public synchronized void markRejected(String detail) {
        if (callbackReceived || !RUNNING.equals(status)) {
            return;
        }
        this.status = REJECTED;
        this.message = detail;
        this.updatedAt = System.currentTimeMillis();
    }

    public synchronized void markFailed(String detail) {
        if (callbackReceived || !RUNNING.equals(status)) {
            return;
        }
        this.status = FAILED;
        this.message = detail;
        this.updatedAt = System.currentTimeMillis();
    }

    /**
     * Waits up to {@code waitMs} for a callback. When the wait expires while still
     * {@code RUNNING}, the record becomes {@code TIMEOUT} but stays eligible for a late
     * callback. {@code waitMs <= 0} means asynchronous mode: return immediately.
     */
    public void awaitCallback(long waitMs) {
        if (waitMs <= 0) {
            return;
        }
        long deadline = System.currentTimeMillis() + waitMs;
        synchronized (this) {
            while (!callbackReceived && RUNNING.equals(status)) {
                long remaining = deadline - System.currentTimeMillis();
                if (remaining <= 0) {
                    break;
                }
                try {
                    wait(remaining);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
            if (!callbackReceived && RUNNING.equals(status)) {
                this.status = TIMEOUT;
                this.message = "No callback within " + waitMs
                        + " ms; executor accepted the trigger, waiting for a late callback";
                this.updatedAt = System.currentTimeMillis();
            }
        }
    }

    /**
     * Applies an execution callback. First callback wins for terminal states; callbacks
     * arriving while {@code RUNNING} or after a wait {@code TIMEOUT} update the record.
     *
     * @return true when the record was updated
     */
    public synchronized boolean applyCallback(int handleCode, String handleMsg) {
        if (callbackReceived) {
            return false;
        }
        if (!RUNNING.equals(status) && !TIMEOUT.equals(status)) {
            return false;
        }
        boolean late = TIMEOUT.equals(status);
        long now = System.currentTimeMillis();
        this.callbackReceived = true;
        this.handleCode = handleCode;
        this.callbackAt = now;
        this.result = handleMsg;
        this.status = callbackStatus(handleCode);
        String suffix = late ? " (received after wait timeout)" : "";
        this.message = switch (handleCode) {
            case 200 -> "callback success (handleCode=200)" + suffix;
            case 500 -> "callback failed (handleCode=500)" + suffix;
            case 502 -> "callback timeout (handleCode=502)" + suffix;
            default -> "callback finished with handleCode=" + handleCode + suffix;
        };
        this.updatedAt = now;
        notifyAll();
        return true;
    }

    private static String callbackStatus(int handleCode) {
        if (handleCode == 200) {
            return SUCCESS;
        }
        if (handleCode == 502) {
            return TIMEOUT;
        }
        return FAILED;
    }

    public synchronized Map<String, Object> snapshot() {
        Map<String, Object> view = new LinkedHashMap<>();
        view.put("id", id);
        view.put("logId", logId);
        view.put("appName", appName);
        view.put("jobHandler", jobHandler);
        view.put("executorParams", executorParams);
        view.put("executorAddress", executorAddress);
        view.put("jobId", jobId);
        view.put("status", status);
        view.put("message", message);
        view.put("result", result);
        view.put("handleCode", handleCode);
        view.put("createdAt", createdAt);
        view.put("updatedAt", updatedAt);
        view.put("callbackAt", callbackAt);
        return view;
    }
}
