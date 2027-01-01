package io.mwone.plugins.eureka;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Eureka plugin configuration ({@code sim.plugins.eureka.*}).
 */
@ConfigurationProperties(prefix = "sim.plugins.eureka")
public class EurekaProperties {

    /**
     * Eureka Server ports. All of them share one in-memory registry and delta queue.
     */
    private List<Integer> ports = new ArrayList<>(List.of(8761, 8762));

    /**
     * Fixed lease duration: an instance that has not renewed for this long is evicted.
     */
    private int leaseExpirationDurationSeconds = 90;

    /**
     * Interval of the background lease-eviction sweep (reads also evict lazily).
     */
    private long evictionIntervalMs = 5000L;

    /**
     * How long a registry change stays in the delta queue (Eureka default: 3 minutes).
     */
    private long deltaRetentionMs = 180_000L;

    public List<Integer> getPorts() {
        return ports;
    }

    public void setPorts(List<Integer> ports) {
        this.ports = ports == null ? new ArrayList<>() : new ArrayList<>(ports);
    }

    public int getLeaseExpirationDurationSeconds() {
        return leaseExpirationDurationSeconds;
    }

    public void setLeaseExpirationDurationSeconds(int leaseExpirationDurationSeconds) {
        this.leaseExpirationDurationSeconds = leaseExpirationDurationSeconds;
    }

    public long getEvictionIntervalMs() {
        return evictionIntervalMs;
    }

    public void setEvictionIntervalMs(long evictionIntervalMs) {
        this.evictionIntervalMs = evictionIntervalMs;
    }

    public long getDeltaRetentionMs() {
        return deltaRetentionMs;
    }

    public void setDeltaRetentionMs(long deltaRetentionMs) {
        this.deltaRetentionMs = deltaRetentionMs;
    }
}
