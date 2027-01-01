package io.mwone.plugins.redis;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;

/**
 * In-memory key/value storage shared by every Redis node of the plugin (all modes).
 * Mutations bump per-key (or per-database flush) versions so WATCH/EXEC can detect changes.
 */
final class RedisStore {

    static final String STRING = "string";
    static final String HASH = "hash";
    static final String LIST = "list";
    static final String SET = "set";
    static final String ZSET = "zset";

    static final class Entry {
        final String type;
        byte[] string;
        LinkedHashMap<String, byte[]> hash;
        ArrayList<byte[]> list;
        LinkedHashSet<String> set;
        LinkedHashMap<String, Double> zset;
        long expireAt;

        Entry(String type) {
            this.type = type;
        }
    }

    static final class Db {
        final LinkedHashMap<String, Entry> entries = new LinkedHashMap<>();
        long flushVersion;
    }

    private final Map<Integer, Db> dbs = new HashMap<>();
    private final Map<String, Long> keyVersions = new HashMap<>();
    private long versionSequence;

    Db db(int index) {
        return dbs.computeIfAbsent(index, k -> new Db());
    }

    Entry get(int dbIndex, String key) {
        Db db = db(dbIndex);
        Entry entry = db.entries.get(key);
        if (entry != null && entry.expireAt > 0 && entry.expireAt <= System.currentTimeMillis()) {
            db.entries.remove(key);
            markModified(dbIndex, key);
            return null;
        }
        return entry;
    }

    Entry getOrCreate(int dbIndex, String key, String type) {
        Entry entry = get(dbIndex, key);
        if (entry == null) {
            entry = new Entry(type);
            db(dbIndex).entries.put(key, entry);
            markModified(dbIndex, key);
        }
        return entry;
    }

    Entry put(int dbIndex, String key, Entry entry) {
        db(dbIndex).entries.put(key, entry);
        markModified(dbIndex, key);
        return entry;
    }

    boolean remove(int dbIndex, String key) {
        boolean removed = db(dbIndex).entries.remove(key) != null;
        if (removed) {
            markModified(dbIndex, key);
        }
        return removed;
    }

    void removeEntryIfEmpty(int dbIndex, String key, Entry entry) {
        if ((entry.type.equals(LIST) && entry.list != null && entry.list.isEmpty())
                || (entry.type.equals(HASH) && entry.hash != null && entry.hash.isEmpty())
                || (entry.type.equals(SET) && entry.set != null && entry.set.isEmpty())
                || (entry.type.equals(ZSET) && entry.zset != null && entry.zset.isEmpty())) {
            remove(dbIndex, key);
        }
    }

    long keyVersion(int dbIndex, String key) {
        return keyVersions.getOrDefault(dbIndex + "\u0000" + key, 0L);
    }

    long flushVersion(int dbIndex) {
        return db(dbIndex).flushVersion;
    }

    void markModified(int dbIndex, String key) {
        versionSequence++;
        keyVersions.put(dbIndex + "\u0000" + key, versionSequence);
    }

    List<String> keys(int dbIndex) {
        Db db = db(dbIndex);
        List<String> keys = new ArrayList<>(db.entries.size());
        long now = System.currentTimeMillis();
        var iterator = db.entries.entrySet().iterator();
        while (iterator.hasNext()) {
            var e = iterator.next();
            if (e.getValue().expireAt > 0 && e.getValue().expireAt <= now) {
                iterator.remove();
                markModified(dbIndex, e.getKey());
            } else {
                keys.add(e.getKey());
            }
        }
        return keys;
    }

    int purgeExpired() {
        long now = System.currentTimeMillis();
        int removed = 0;
        for (Map.Entry<Integer, Db> dbEntry : dbs.entrySet()) {
            int dbIndex = dbEntry.getKey();
            Db db = dbEntry.getValue();
            var iterator = db.entries.entrySet().iterator();
            while (iterator.hasNext()) {
                var e = iterator.next();
                if (e.getValue().expireAt > 0 && e.getValue().expireAt <= now) {
                    iterator.remove();
                    markModified(dbIndex, e.getKey());
                    removed++;
                }
            }
        }
        return removed;
    }

    int dbsize(int dbIndex) {
        return keys(dbIndex).size();
    }

    void flushDb(int dbIndex) {
        Db db = db(dbIndex);
        if (!db.entries.isEmpty()) {
            for (String key : db.entries.keySet()) {
                markModified(dbIndex, key);
            }
            db.entries.clear();
        }
        db.flushVersion++;
    }

    void flushAll() {
        for (int dbIndex : new ArrayList<>(dbs.keySet())) {
            flushDb(dbIndex);
        }
    }

    // ------------------------------------------------------------------ TTL helpers

    void setExpire(int dbIndex, String key, Entry entry, long expireAt) {
        entry.expireAt = expireAt;
        markModified(dbIndex, key);
    }

    void persist(int dbIndex, String key, Entry entry) {
        if (entry.expireAt != 0) {
            entry.expireAt = 0;
            markModified(dbIndex, key);
        }
    }

    long ttlMs(int dbIndex, Entry entry) {
        if (entry.expireAt <= 0) {
            return -1L;
        }
        long remaining = entry.expireAt - System.currentTimeMillis();
        return remaining < 0 ? -2L : remaining;
    }

    int databaseCount() {
        return 16;
    }
}