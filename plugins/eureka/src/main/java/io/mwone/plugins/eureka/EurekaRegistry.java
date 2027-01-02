package io.mwone.plugins.eureka;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * In-memory Eureka registry shared by every Eureka Server port. Implements instance leases,
 * a fixed-duration expiry policy (no self-preservation), and a delta queue that keeps the
 * latest change per instance for {@code deltaRetentionMs}.
 *
 * <p>The {@code apps__hashcode} value is the same reconciliation hash computed by
 * eureka-client's {@code Applications.getReconcileHashCode()} (status names in sorted order,
 * {@code NAME_count_} repeated), so clients using delta pulls stay in sync without falling
 * back to full fetches.
 */
public class EurekaRegistry {

    private static final Logger log = LoggerFactory.getLogger(EurekaRegistry.class);
    private static final Set<String> VALID_STATUSES = EurekaInstance.STATUSES;

    private final EurekaProperties properties;
    private final Object lock = new Object();
    private final Map<String, Map<String, EurekaInstance>> registry = new LinkedHashMap<>();
    private final LinkedHashMap<String, Change> recentChanges = new LinkedHashMap<>();
    private long version;

    public EurekaRegistry(EurekaProperties properties) {
        this.properties = properties;
    }

    /** One application in a registry snapshot. */
    public record ApplicationSnapshot(String name, List<EurekaInstance> instances) {
    }

    /** Applications payload shared by full, delta and VIP responses. */
    public record ApplicationsSnapshot(long version, String appsHashCode,
            List<ApplicationSnapshot> applications) {
    }

    private record Change(EurekaInstance instance, long changedAt) {
    }

    /**
     * Registers (or refreshes) an instance. Returns HTTP 204.
     */
    public int register(EurekaInstance incoming) {
        String app = incoming.app.trim().toUpperCase(Locale.ROOT);
        incoming.app = app;
        synchronized (lock) {
            long now = System.currentTimeMillis();
            Map<String, EurekaInstance> appMap = registry.computeIfAbsent(app, k -> new LinkedHashMap<>());
            EurekaInstance existing = appMap.get(incoming.instanceId);
            EurekaInstance stored;
            if (existing != null && existing.lastDirtyTimestamp > incoming.lastDirtyTimestamp) {
                // Registry copy is newer: keep it, just refresh the lease and advertise ADDED.
                stored = existing;
                stored.lastRenewalAt = now;
                stored.leaseInfo.lastRenewalTimestamp = now;
                recordChangeLocked(stored, "ADDED", now);
            } else {
                stored = incoming;
                stored.registeredAt = now;
                stored.lastRenewalAt = now;
                if (stored.lastDirtyTimestamp <= 0) {
                    stored.lastDirtyTimestamp = now;
                }
                stored.leaseInfo.registrationTimestamp = now;
                stored.leaseInfo.lastRenewalTimestamp = now;
                stored.leaseInfo.evictionTimestamp = 0L;
                stored.leaseInfo.durationInSecs = properties.getLeaseExpirationDurationSeconds();
                if (stored.leaseInfo.renewalIntervalInSecs <= 0) {
                    stored.leaseInfo.renewalIntervalInSecs = 30;
                }
                if (existing != null && !"UNKNOWN".equals(existing.overriddenStatus)
                        && "UNKNOWN".equals(stored.overriddenStatus)) {
                    stored.overriddenStatus = existing.overriddenStatus;
                }
                if (!"UNKNOWN".equals(stored.overriddenStatus)) {
                    stored.status = stored.overriddenStatus;
                }
                stored.serviceUpAt = "UP".equals(stored.status) ? now : 0L;
                stored.leaseInfo.serviceUpTimestamp = stored.serviceUpAt;
                appMap.put(stored.instanceId, stored);
                recordChangeLocked(stored, "ADDED", now);
            }
            log.debug("Registered {}/{} status={} (changed versions: {})", app, stored.instanceId, stored.status, version);
            return 204;
        }
    }

    /**
     * Renews a lease. Returns 200 or 404 (unknown instance / dirty timestamp newer than
     * the registry, which tells the client to re-register).
     */
    public int renew(String appName, String id, String lastDirtyTimestamp) {
        String app = appName.trim().toUpperCase(Locale.ROOT);
        synchronized (lock) {
            EurekaInstance instance = findLocked(app, id);
            if (instance == null) {
                return 404;
            }
            Long incoming = parseLong(lastDirtyTimestamp);
            if (incoming != null && incoming > instance.lastDirtyTimestamp) {
                return 404;
            }
            if ("UNKNOWN".equals(instance.overriddenStatus) && "UNKNOWN".equals(instance.status)) {
                // Status override was removed; the client must re-register (real Eureka behaviour).
                return 404;
            }
            long now = System.currentTimeMillis();
            instance.lastRenewalAt = now;
            instance.leaseInfo.lastRenewalTimestamp = now;
            if (!"UNKNOWN".equals(instance.overriddenStatus) && !instance.overriddenStatus.equals(instance.status)) {
                instance.status = instance.overriddenStatus;
                instance.lastUpdatedTimestamp = now;
            }
            return 200;
        }
    }

    /**
     * Cancels an instance. Returns 200 or 404.
     */
    public int cancel(String appName, String id) {
        String app = appName.trim().toUpperCase(Locale.ROOT);
        synchronized (lock) {
            Map<String, EurekaInstance> appMap = registry.get(app);
            EurekaInstance removed = appMap == null ? null : appMap.remove(id);
            if (removed == null) {
                return 404;
            }
            if (appMap.isEmpty()) {
                registry.remove(app);
            }
            long now = System.currentTimeMillis();
            removed.leaseInfo.evictionTimestamp = now;
            recordChangeLocked(removed, "DELETED", now);
            log.debug("Cancelled {}/{}", app, id);
            return 200;
        }
    }

    /**
     * Removes every registered instance for test isolation. Each removed instance is written
     * to the delta queue as DELETED so delta-pulling clients can drop it.
     *
     * @return number of removed instances
     */
    public int resetAll() {
        synchronized (lock) {
            long now = System.currentTimeMillis();
            int removed = 0;
            for (Map.Entry<String, Map<String, EurekaInstance>> appEntry : registry.entrySet()) {
                for (EurekaInstance instance : appEntry.getValue().values()) {
                    instance.leaseInfo.evictionTimestamp = now;
                    recordChangeLocked(instance, "DELETED", now);
                    removed++;
                }
            }
            registry.clear();
            log.debug("Registry reset removed {} instance(s)", removed);
            return removed;
        }
    }

    /**
     * Updates an instance status (override semantics). Returns 200, 404 or 400.
     */
    public int statusUpdate(String appName, String id, String newStatusValue, String lastDirtyTimestamp) {
        String app = appName.trim().toUpperCase(Locale.ROOT);
        if (newStatusValue == null) {
            return 400;
        }
        String newStatus = newStatusValue.trim().toUpperCase(Locale.ROOT);
        if (!VALID_STATUSES.contains(newStatus)) {
            return 400;
        }
        synchronized (lock) {
            EurekaInstance instance = findLocked(app, id);
            if (instance == null) {
                return 404;
            }
            long now = System.currentTimeMillis();
            instance.lastRenewalAt = now;
            instance.leaseInfo.lastRenewalTimestamp = now;
            Long incoming = parseLong(lastDirtyTimestamp);
            if (incoming != null && incoming > instance.lastDirtyTimestamp) {
                instance.lastDirtyTimestamp = incoming;
            }
            if (!instance.status.equals(newStatus)) {
                instance.status = newStatus;
                instance.overriddenStatus = newStatus;
                if ("UP".equals(newStatus)) {
                    instance.serviceUpAt = now;
                    instance.leaseInfo.serviceUpTimestamp = now;
                }
                recordChangeLocked(instance, "MODIFIED", now);
                log.debug("Status updated {}/{} -> {}", app, id, newStatus);
            }
            return 200;
        }
    }

    /**
     * Removes the status override (sets status/overriddenStatus to UNKNOWN unless a value is
     * supplied). Returns 200 or 404.
     */
    public int deleteStatusOverride(String appName, String id, String newStatusValue, String lastDirtyTimestamp) {
        String app = appName.trim().toUpperCase(Locale.ROOT);
        String newStatus = newStatusValue == null || newStatusValue.isBlank()
                ? "UNKNOWN"
                : newStatusValue.trim().toUpperCase(Locale.ROOT);
        if (!VALID_STATUSES.contains(newStatus)) {
            return 400;
        }
        synchronized (lock) {
            EurekaInstance instance = findLocked(app, id);
            if (instance == null) {
                return 404;
            }
            long now = System.currentTimeMillis();
            instance.lastRenewalAt = now;
            instance.leaseInfo.lastRenewalTimestamp = now;
            Long incoming = parseLong(lastDirtyTimestamp);
            if (incoming != null && incoming > instance.lastDirtyTimestamp) {
                instance.lastDirtyTimestamp = incoming;
            }
            if (!"UNKNOWN".equals(instance.overriddenStatus)) {
                instance.overriddenStatus = "UNKNOWN";
                instance.status = newStatus;
                recordChangeLocked(instance, "MODIFIED", now);
                log.debug("Status override removed {}/{} -> {}", app, id, newStatus);
            }
            return 200;
        }
    }

    /**
     * Merges metadata entries. Returns 200 or 404.
     */
    public int updateMetadata(String appName, String id, Map<String, String> entries) {
        String app = appName.trim().toUpperCase(Locale.ROOT);
        synchronized (lock) {
            EurekaInstance instance = findLocked(app, id);
            if (instance == null) {
                return 404;
            }
            long now = System.currentTimeMillis();
            instance.metadata.putAll(entries);
            instance.lastRenewalAt = now;
            instance.leaseInfo.lastRenewalTimestamp = now;
            recordChangeLocked(instance, "MODIFIED", now);
            return 200;
        }
    }

    /**
     * Evicts instances whose lease has not been renewed for the configured duration.
     * Each eviction records a DELETED change so delta clients remove the instance.
     */
    public int evictExpired() {
        synchronized (lock) {
            long now = System.currentTimeMillis();
            int evicted = evictExpiredLocked(now);
            pruneDeltaLocked(now);
            return evicted;
        }
    }

    public ApplicationsSnapshot fullRegistry() {
        synchronized (lock) {
            long now = System.currentTimeMillis();
            evictExpiredLocked(now);
            pruneDeltaLocked(now);
            return fullSnapshotLocked();
        }
    }

    public ApplicationsSnapshot delta() {
        synchronized (lock) {
            long now = System.currentTimeMillis();
            evictExpiredLocked(now);
            pruneDeltaLocked(now);
            Map<String, ApplicationSnapshot> apps = new LinkedHashMap<>();
            for (Change change : recentChanges.values()) {
                EurekaInstance instance = change.instance();
                ApplicationSnapshot app = apps.computeIfAbsent(instance.app, name -> new ApplicationSnapshot(name, new ArrayList<>()));
                app.instances().add(instance);
            }
            return new ApplicationsSnapshot(version, reconcileHashLocked(), new ArrayList<>(apps.values()));
        }
    }

    public ApplicationSnapshot application(String appName) {
        String app = appName.trim().toUpperCase(Locale.ROOT);
        synchronized (lock) {
            long now = System.currentTimeMillis();
            evictExpiredLocked(now);
            Map<String, EurekaInstance> appMap = registry.get(app);
            if (appMap == null || appMap.isEmpty()) {
                return null;
            }
            return snapshotOfApp(app, appMap);
        }
    }

    public EurekaInstance instance(String appName, String id) {
        String app = appName.trim().toUpperCase(Locale.ROOT);
        synchronized (lock) {
            long now = System.currentTimeMillis();
            evictExpiredLocked(now);
            EurekaInstance instance = findLocked(app, id);
            return instance == null ? null : snapshot(instance);
        }
    }

    /** Global lookup by instance id (used by {@code /eureka/instances/{id}}). */
    public EurekaInstance instanceById(String id) {
        synchronized (lock) {
            long now = System.currentTimeMillis();
            evictExpiredLocked(now);
            for (Map<String, EurekaInstance> appMap : registry.values()) {
                EurekaInstance instance = appMap.get(id);
                if (instance != null) {
                    return snapshot(instance);
                }
            }
            return null;
        }
    }

    public ApplicationsSnapshot vipRegistry(String vip, boolean secure) {
        synchronized (lock) {
            long now = System.currentTimeMillis();
            evictExpiredLocked(now);
            List<ApplicationSnapshot> apps = new ArrayList<>();
            Map<String, List<EurekaInstance>> grouped = new LinkedHashMap<>();
            for (Map.Entry<String, Map<String, EurekaInstance>> appEntry : registry.entrySet()) {
                for (EurekaInstance instance : appEntry.getValue().values()) {
                    String candidate = secure ? instance.secureVipAddress : instance.vipAddress;
                    if (candidate != null && candidate.equalsIgnoreCase(vip)) {
                        grouped.computeIfAbsent(appEntry.getKey(), k -> new ArrayList<>()).add(snapshot(instance));
                    }
                }
            }
            for (Map.Entry<String, List<EurekaInstance>> entry : grouped.entrySet()) {
                apps.add(new ApplicationSnapshot(entry.getKey(), List.copyOf(entry.getValue())));
            }
            return new ApplicationsSnapshot(version, reconcileHashOf(apps), apps);
        }
    }

    /** Snapshot for the index-page admin API. */
    public List<EurekaInstance> allInstances() {
        synchronized (lock) {
            long now = System.currentTimeMillis();
            evictExpiredLocked(now);
            List<EurekaInstance> all = new ArrayList<>();
            for (Map<String, EurekaInstance> appMap : registry.values()) {
                for (EurekaInstance instance : appMap.values()) {
                    all.add(snapshot(instance));
                }
            }
            return all;
        }
    }

    private EurekaInstance findLocked(String app, String id) {
        Map<String, EurekaInstance> appMap = registry.get(app);
        return appMap == null ? null : appMap.get(id);
    }

    private int evictExpiredLocked(long now) {
        long leaseMs = Math.max(1, properties.getLeaseExpirationDurationSeconds()) * 1000L;
        int evicted = 0;
        var appIterator = registry.entrySet().iterator();
        while (appIterator.hasNext()) {
            Map.Entry<String, Map<String, EurekaInstance>> appEntry = appIterator.next();
            var instanceIterator = appEntry.getValue().entrySet().iterator();
            while (instanceIterator.hasNext()) {
                EurekaInstance instance = instanceIterator.next().getValue();
                if (now - instance.lastRenewalAt > leaseMs) {
                    instanceIterator.remove();
                    instance.leaseInfo.evictionTimestamp = now;
                    recordChangeLocked(instance, "DELETED", now);
                    evicted++;
                    log.info("Lease expired: {}/{}", instance.app, instance.instanceId);
                }
            }
            if (appEntry.getValue().isEmpty()) {
                appIterator.remove();
            }
        }
        return evicted;
    }

    private void pruneDeltaLocked(long now) {
        long retention = Math.max(1000L, properties.getDeltaRetentionMs());
        recentChanges.entrySet().removeIf(entry -> now - entry.getValue().changedAt() > retention);
    }

    private void recordChangeLocked(EurekaInstance instance, String action, long now) {
        instance.lastUpdatedTimestamp = now;
        EurekaInstance snapshot = snapshot(instance);
        snapshot.actionType = action;
        snapshot.lastUpdatedTimestamp = now;
        String key = instance.app + '\u0000' + instance.instanceId;
        recentChanges.remove(key);
        recentChanges.put(key, new Change(snapshot, now));
        version++;
    }

    private ApplicationsSnapshot fullSnapshotLocked() {
        List<ApplicationSnapshot> apps = new ArrayList<>();
        for (Map.Entry<String, Map<String, EurekaInstance>> entry : registry.entrySet()) {
            if (!entry.getValue().isEmpty()) {
                apps.add(snapshotOfApp(entry.getKey(), entry.getValue()));
            }
        }
        return new ApplicationsSnapshot(version, reconcileHashLocked(), apps);
    }

    private ApplicationSnapshot snapshotOfApp(String app, Map<String, EurekaInstance> appMap) {
        List<EurekaInstance> instances = new ArrayList<>();
        for (EurekaInstance instance : appMap.values()) {
            instances.add(snapshot(instance));
        }
        return new ApplicationSnapshot(app, List.copyOf(instances));
    }

    private static EurekaInstance snapshot(EurekaInstance instance) {
        EurekaInstance copy = instance.copy();
        copy.actionType = null;
        return copy;
    }

    private String reconcileHashLocked() {
        List<ApplicationSnapshot> apps = new ArrayList<>();
        for (Map.Entry<String, Map<String, EurekaInstance>> entry : registry.entrySet()) {
            apps.add(snapshotOfApp(entry.getKey(), entry.getValue()));
        }
        return reconcileHashOf(apps);
    }

    /**
     * Same algorithm as eureka-client's {@code Applications.getReconcileHashCode()}:
     * status names in TreeMap order, each present status as {@code NAME_count_}.
     */
    static String reconcileHashOf(List<ApplicationSnapshot> applications) {
        Map<String, Integer> counts = new TreeMap<>();
        for (ApplicationSnapshot app : applications) {
            for (EurekaInstance instance : app.instances()) {
                counts.merge(instance.status, 1, Integer::sum);
            }
        }
        StringBuilder hash = new StringBuilder();
        for (Map.Entry<String, Integer> entry : counts.entrySet()) {
            if (entry.getValue() > 0) {
                hash.append(entry.getKey()).append('_').append(entry.getValue()).append('_');
            }
        }
        return hash.toString();
    }

    static Long parseLong(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        try {
            return Long.valueOf(value.trim());
        } catch (NumberFormatException e) {
            return null;
        }
    }
}
