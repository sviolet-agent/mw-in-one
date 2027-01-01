package io.mwone.plugins.xxljob;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * In-memory EXECUTOR registry maintained from {@code /api/registry} heartbeats.
 *
 * <p>Entries are keyed by appName + address. A repeated registration refreshes
 * {@code lastRegistryTime} while keeping the original {@code registeredAt}. Entries not
 * refreshed for {@code executor-timeout-seconds} are treated as dead and excluded from
 * lookups and listings (and swept in the background by the plugin).
 */
public final class XxlJobRegistry {

    public static final String GROUP_EXECUTOR = "EXECUTOR";

    public record ExecutorEntry(String appName, String address, long registeredAt, long lastRegistryTime) {
    }

    private final ConcurrentMap<String, ExecutorEntry> entries = new ConcurrentHashMap<>();
    private final XxlJobProperties properties;

    public XxlJobRegistry(XxlJobProperties properties) {
        this.properties = properties;
    }

    public long timeoutMs() {
        return Math.max(1, properties.getExecutorTimeoutSeconds()) * 1000L;
    }

    public boolean register(String appName, String address) {
        if (isBlank(appName) || isBlank(address)) {
            return false;
        }
        long now = System.currentTimeMillis();
        entries.compute(keyOf(appName, address), (key, existing) -> new ExecutorEntry(
                appName, address, existing == null ? now : existing.registeredAt(), now));
        return true;
    }

    public boolean remove(String appName, String address) {
        if (isBlank(appName) || isBlank(address)) {
            return false;
        }
        return entries.remove(keyOf(appName, address)) != null;
    }

    /**
     * First alive executor for an appName: earliest registration time wins, then address.
     */
    public ExecutorEntry firstAlive(String appName) {
        if (isBlank(appName)) {
            return null;
        }
        long now = System.currentTimeMillis();
        long timeout = timeoutMs();
        return entries.values().stream()
                .filter(entry -> entry.appName().equals(appName))
                .filter(entry -> alive(entry, now, timeout))
                .min(Comparator.comparingLong(ExecutorEntry::registeredAt)
                        .thenComparing(ExecutorEntry::address))
                .orElse(null);
    }

    /**
     * Alive executors ordered by appName, registration time and address.
     */
    public List<ExecutorEntry> aliveExecutors() {
        long now = System.currentTimeMillis();
        long timeout = timeoutMs();
        evictExpired(now);
        List<ExecutorEntry> alive = new ArrayList<>();
        for (ExecutorEntry entry : entries.values()) {
            if (alive(entry, now, timeout)) {
                alive.add(entry);
            }
        }
        alive.sort(Comparator.comparing(ExecutorEntry::appName)
                .thenComparingLong(ExecutorEntry::registeredAt)
                .thenComparing(ExecutorEntry::address));
        return alive;
    }

    public int evictExpired() {
        return evictExpired(System.currentTimeMillis());
    }

    private int evictExpired(long now) {
        long timeout = timeoutMs();
        int removed = 0;
        for (ExecutorEntry entry : entries.values()) {
            if (!alive(entry, now, timeout) && entries.remove(keyOf(entry.appName(), entry.address()), entry)) {
                removed++;
            }
        }
        return removed;
    }

    private static boolean alive(ExecutorEntry entry, long now, long timeoutMs) {
        return now - entry.lastRegistryTime() <= timeoutMs;
    }

    private static String keyOf(String appName, String address) {
        return appName + '\u0000' + address;
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}
