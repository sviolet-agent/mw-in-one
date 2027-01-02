package io.mwone.plugins.xxljob;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Bounded in-memory trigger record store, newest first.
 */
public final class XxlJobRecordStore {

    private final int maxRecords;
    private final ConcurrentMap<Long, XxlJobRecord> byId = new ConcurrentHashMap<>();
    private final Deque<Long> order = new ArrayDeque<>();
    private final Object orderLock = new Object();

    public XxlJobRecordStore(XxlJobProperties properties) {
        this.maxRecords = Math.max(1, properties.getMaxRecords());
    }

    public int maxRecords() {
        return maxRecords;
    }

    public void add(XxlJobRecord record) {
        synchronized (orderLock) {
            byId.put(record.id(), record);
            order.addFirst(record.id());
            while (order.size() > maxRecords) {
                Long evicted = order.removeLast();
                if (evicted != null) {
                    byId.remove(evicted);
                }
            }
        }
    }

    public XxlJobRecord find(long id) {
        return byId.get(id);
    }

    /**
     * Returns up to {@code limit} newest records as snapshots. A non-positive limit yields
     * an empty list; values above max-records are clamped to max-records.
     */
    public List<Map<String, Object>> list(int limit) {
        return list(limit, null);
    }

    /**
     * Returns up to {@code limit} newest records, optionally filtered by exact status.
     * The filter is applied before the limit is taken.
     */
    public List<Map<String, Object>> list(int limit, String status) {
        int effective = limit <= 0 ? 0 : Math.min(limit, maxRecords);
        List<Map<String, Object>> result = new ArrayList<>(effective);
        if (effective == 0) {
            return result;
        }
        synchronized (orderLock) {
            for (Long id : order) {
                if (result.size() >= effective) {
                    break;
                }
                XxlJobRecord record = byId.get(id);
                if (record == null) {
                    continue;
                }
                if (status != null && !status.equalsIgnoreCase(record.status())) {
                    continue;
                }
                result.add(record.snapshot());
            }
        }
        return result;
    }

    /**
     * Removes records (all when status is null, otherwise only matching records).
     *
     * @return number of removed records
     */
    public int clear(String status) {
        synchronized (orderLock) {
            int removed = 0;
            Iterator<Long> iterator = order.iterator();
            while (iterator.hasNext()) {
                Long id = iterator.next();
                XxlJobRecord record = byId.get(id);
                if (record != null && (status == null || status.equalsIgnoreCase(record.status()))) {
                    byId.remove(id);
                    iterator.remove();
                    removed++;
                }
            }
            return removed;
        }
    }

    public boolean applyCallback(long logId, int handleCode, String handleMsg) {
        XxlJobRecord record = byId.get(logId);
        return record != null && record.applyCallback(handleCode, handleMsg);
    }
}
