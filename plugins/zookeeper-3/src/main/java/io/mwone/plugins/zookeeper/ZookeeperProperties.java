package io.mwone.plugins.zookeeper;

import java.util.ArrayList;
import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Configuration for the ZooKeeper simulator ({@code sim.plugins.zookeeper-3.*}).
 */
@ConfigurationProperties(prefix = "sim.plugins.zookeeper-3")
public class ZookeeperProperties {

    private boolean enabled = true;

    /** Client ports of the single node or of a multi-port ensemble sharing one in-memory state. */
    private List<Integer> ports = new ArrayList<>(List.of(2181, 2182, 2183));

    /** Lower bound for the client-requested session timeout. */
    private int minSessionTimeoutMs = 1000;

    /** Upper bound for the client-requested session timeout. */
    private int maxSessionTimeoutMs = 60000;

    /** Session expiry sweep interval in milliseconds. */
    private long sessionSweepIntervalMs = 200;

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public List<Integer> getPorts() {
        return ports;
    }

    public void setPorts(List<Integer> ports) {
        this.ports = ports;
    }

    public int getMinSessionTimeoutMs() {
        return minSessionTimeoutMs;
    }

    public void setMinSessionTimeoutMs(int minSessionTimeoutMs) {
        this.minSessionTimeoutMs = minSessionTimeoutMs;
    }

    public int getMaxSessionTimeoutMs() {
        return maxSessionTimeoutMs;
    }

    public void setMaxSessionTimeoutMs(int maxSessionTimeoutMs) {
        this.maxSessionTimeoutMs = maxSessionTimeoutMs;
    }

    public long getSessionSweepIntervalMs() {
        return sessionSweepIntervalMs;
    }

    public void setSessionSweepIntervalMs(long sessionSweepIntervalMs) {
        this.sessionSweepIntervalMs = sessionSweepIntervalMs;
    }
}
