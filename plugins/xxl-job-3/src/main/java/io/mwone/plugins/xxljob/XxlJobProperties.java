package io.mwone.plugins.xxljob;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * XXL-JOB 3.4.2 admin simulator configuration ({@code sim.plugins.xxl-job-3.*}).
 */
@ConfigurationProperties(prefix = "sim.plugins.xxl-job-3")
public class XxlJobProperties {

    /**
     * Enable the plugin (packaged plugins are enabled by default).
     */
    private boolean enabled = true;

    /**
     * Admin data-plane port: serves {@code /api/registry}, {@code /api/registryRemove}
     * and {@code /api/callback}; executors register against this port.
     */
    private int port = 8081;

    /**
     * Shared access token checked against the {@code XXL-JOB-ACCESS-TOKEN} header on
     * admin routes and sent to executors on {@code /run}. Blank disables the check.
     */
    private String accessToken = "default_token";

    /**
     * An executor is considered alive while its last registration/heartbeat is newer
     * than this many seconds (XXL-JOB 3.4.2 default: {@code BEAT_TIMEOUT * 3 = 90}).
     */
    private int executorTimeoutSeconds = 90;

    /**
     * HTTP connect/read timeout in milliseconds when calling an executor's {@code /run}.
     */
    private long executorRequestTimeoutMs = 3000L;

    /**
     * Default wait in milliseconds for the execution callback. Clamped to 0..10000.
     */
    private long waitMs = 3000L;

    /**
     * Maximum number of trigger records kept in memory (oldest are evicted first).
     */
    private int maxRecords = 200;

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public int getPort() {
        return port;
    }

    public void setPort(int port) {
        this.port = port;
    }

    public String getAccessToken() {
        return accessToken;
    }

    public void setAccessToken(String accessToken) {
        this.accessToken = accessToken;
    }

    public int getExecutorTimeoutSeconds() {
        return executorTimeoutSeconds;
    }

    public void setExecutorTimeoutSeconds(int executorTimeoutSeconds) {
        this.executorTimeoutSeconds = executorTimeoutSeconds;
    }

    public long getExecutorRequestTimeoutMs() {
        return executorRequestTimeoutMs;
    }

    public void setExecutorRequestTimeoutMs(long executorRequestTimeoutMs) {
        this.executorRequestTimeoutMs = executorRequestTimeoutMs;
    }

    public long getWaitMs() {
        return waitMs;
    }

    public void setWaitMs(long waitMs) {
        this.waitMs = waitMs;
    }

    public int getMaxRecords() {
        return maxRecords;
    }

    public void setMaxRecords(int maxRecords) {
        this.maxRecords = maxRecords;
    }
}
