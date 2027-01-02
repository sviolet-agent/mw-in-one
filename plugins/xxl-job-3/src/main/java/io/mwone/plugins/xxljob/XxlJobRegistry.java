package io.mwone.plugins.xxljob;

import java.net.URI;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * In-memory EXECUTOR registry maintained from {@code /api/registry} heartbeats.
 *
 * <p>Entries are keyed by appName + address. A repeated registration refreshes
 * {@code lastRegistryTime} while keeping the original {@code registeredAt}. Entries not
 * refreshed for {@code executor-timeout-seconds} are treated as dead and excluded from
 * trigger target selection and the default executor listing. Dead entries stay in the registry
 * so they can be inspected with {@code includeExpired=true} and removed through the management
 * API.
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

    public boolean contains(String appName, String address) {
        if (isBlank(appName) || isBlank(address)) {
            return false;
        }
        return entries.containsKey(keyOf(appName, address));
    }

    /**
     * Removes all entries whose address matches (normalized comparison), optionally limited
     * to one appName. Returns the number of removed entries.
     */
    public int removeByAddress(String address, String appName) {
        if (isBlank(address)) {
            return 0;
        }
        String wanted = normalizeAddress(address);
        List<String> keys = new ArrayList<>();
        for (ExecutorEntry entry : entries.values()) {
            if (!isBlank(appName) && !entry.appName().equals(appName.trim())) {
                continue;
            }
            if (normalizeAddress(entry.address()).equals(wanted)) {
                keys.add(keyOf(entry.appName(), entry.address()));
            }
        }
        int removed = 0;
        for (String key : keys) {
            if (entries.remove(key) != null) {
                removed++;
            }
        }
        return removed;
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
     * First alive executor for an appName matching an explicit address (normalized comparison).
     */
    public ExecutorEntry findAlive(String appName, String address) {
        if (isBlank(appName) || isBlank(address)) {
            return null;
        }
        long now = System.currentTimeMillis();
        long timeout = timeoutMs();
        String wanted = normalizeAddress(address);
        return entries.values().stream()
                .filter(entry -> entry.appName().equals(appName.trim()))
                .filter(entry -> normalizeAddress(entry.address()).equals(wanted))
                .filter(entry -> alive(entry, now, timeout))
                .min(Comparator.comparingLong(ExecutorEntry::registeredAt)
                        .thenComparing(ExecutorEntry::address))
                .orElse(null);
    }

    /**
     * Alive executors ordered by appName, registration time and address.
     */
    public List<ExecutorEntry> aliveExecutors() {
        return executors(false);
    }

    /**
     * Executors ordered by appName, registration time and address. Expired entries are
     * included only when {@code includeExpired} is true.
     */
    public List<ExecutorEntry> executors(boolean includeExpired) {
        long now = System.currentTimeMillis();
        long timeout = timeoutMs();
        List<ExecutorEntry> alive = new ArrayList<>();
        for (ExecutorEntry entry : entries.values()) {
            if (includeExpired || alive(entry, now, timeout)) {
                alive.add(entry);
            }
        }
        alive.sort(Comparator.comparing(ExecutorEntry::appName)
                .thenComparingLong(ExecutorEntry::registeredAt)
                .thenComparing(ExecutorEntry::address));
        return alive;
    }

    public boolean isAlive(ExecutorEntry entry) {
        return alive(entry, System.currentTimeMillis(), timeoutMs());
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

    /**
     * Normalizes an executor address for comparison: trims, adds http:// when no scheme is
     * present, strips trailing slashes and lower-cases the host/scheme part.
     */
    public static String normalizeAddress(String address) {
        if (address == null) {
            return "";
        }
        String value = address.trim();
        if (!value.regionMatches(true, 0, "http://", 0, 7)
                && !value.regionMatches(true, 0, "https://", 0, 8)) {
            value = "http://" + value;
        }
        while (value.endsWith("/")) {
            value = value.substring(0, value.length() - 1);
        }
        return value.toLowerCase(Locale.ROOT);
    }

    /** True when the address points at a loopback or unspecified host. */
    public static boolean isLoopbackAddress(String address) {
        if (isBlank(address)) {
            return false;
        }
        try {
            URI uri = URI.create(normalizeAddress(address));
            String host = uri.getHost();
            if (host == null) {
                return false;
            }
            host = host.toLowerCase(Locale.ROOT);
            if (host.startsWith("[") && host.endsWith("]")) {
                host = host.substring(1, host.length() - 1);
            }
            return host.equals("localhost") || host.startsWith("127.") || host.equals("0.0.0.0")
                    || host.equals("::1") || host.equals("0:0:0:0:0:0:0:1");
        } catch (RuntimeException e) {
            return false;
        }
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}
