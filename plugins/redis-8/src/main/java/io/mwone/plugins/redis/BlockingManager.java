package io.mwone.plugins.redis;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * Non-blocking implementation of BLPOP/BRPOP/BLMOVE/BRPOPLPUSH/BZPOPMIN/BZPOPMAX.
 * Waiters are registered per (db, key); push/zadd handlers call {@link #signalKey(int, String)}
 * after modifying the store, and a scheduled task answers the timeout with a null array.
 */
final class BlockingManager {

    enum Type { LPOP, RPOP, ZMIN, ZMAX, MOVE }

    static final class BlockOp {
        final RedisConnection conn;
        final int db;
        final List<String> keys;
        final Type type;
        final String dstKey;
        final boolean fromLeft;
        final boolean toLeft;
        final long timeoutMs;
        boolean done;
        ScheduledFuture<?> timeoutTask;

        BlockOp(RedisConnection conn, int db, List<String> keys, Type type, String dstKey,
                boolean fromLeft, boolean toLeft, long timeoutMs) {
            this.conn = conn;
            this.db = db;
            this.keys = keys;
            this.type = type;
            this.dstKey = dstKey;
            this.fromLeft = fromLeft;
            this.toLeft = toLeft;
            this.timeoutMs = timeoutMs;
        }
    }

    private final RedisEngine engine;
    private final Map<String, List<BlockOp>> waiters = new HashMap<>();

    BlockingManager(RedisEngine engine) {
        this.engine = engine;
    }

    /**
     * Tries to satisfy a blocking command immediately; returns null when the caller must block.
     */
    RespValue tryImmediate(BlockOp op) {
        return tryServe(op);
    }

    /**
     * Registers a waiter (caller already tried {@link #tryImmediate(BlockOp)} and got null).
     */
    void register(BlockOp op) {
        for (String key : op.keys) {
            waiters.computeIfAbsent(waitKey(op.db, key), k -> new ArrayList<>()).add(op);
        }
        if (op.timeoutMs > 0) {
            op.timeoutTask = engine.scheduler().schedule(() -> engine.timeoutBlocked(op), op.timeoutMs, TimeUnit.MILLISECONDS);
        }
    }

    void remove(BlockOp op) {
        for (String key : op.keys) {
            List<BlockOp> list = waiters.get(waitKey(op.db, key));
            if (list != null) {
                list.remove(op);
                if (list.isEmpty()) {
                    waiters.remove(waitKey(op.db, key));
                }
            }
        }
    }

    void cancelFor(RedisConnection conn) {
        for (String key : new ArrayList<>(waiters.keySet())) {
            List<BlockOp> list = waiters.get(key);
            if (list == null) {
                continue;
            }
            for (BlockOp op : new ArrayList<>(list)) {
                if (op.conn == conn) {
                    op.done = true;
                    if (op.timeoutTask != null) {
                        op.timeoutTask.cancel(false);
                    }
                    remove(op);
                }
            }
        }
    }

    void clear() {
        waiters.clear();
    }

    /**
     * Called after a list/zset mutation on {@code key}: serves matching blocked clients.
     */
    void signalKey(int db, String key) {
        while (true) {
            String waitKey = waitKey(db, key);
            List<BlockOp> list = waiters.get(waitKey);
            if (list == null || list.isEmpty()) {
                return;
            }
            BlockOp served = null;
            RespValue reply = null;
            for (BlockOp op : new ArrayList<>(list)) {
                if (op.done) {
                    continue;
                }
                RespValue candidate = tryServe(op);
                if (candidate != null) {
                    served = op;
                    reply = candidate;
                    break;
                }
            }
            if (served == null) {
                return;
            }
            served.done = true;
            if (served.timeoutTask != null) {
                served.timeoutTask.cancel(false);
            }
            remove(served);
            served.conn.send(reply);
        }
    }

    private RespValue tryServe(BlockOp op) {
        if (op.type == Type.MOVE) {
            return tryMove(op);
        }
        for (String key : op.keys) {
            RedisStore.Entry entry = engine.store.get(op.db, key);
            if (entry == null) {
                continue;
            }
            if (op.type == Type.LPOP || op.type == Type.RPOP) {
                if (!RedisStore.LIST.equals(entry.type)) {
                    return RespValue.error("WRONGTYPE Operation against a key holding the wrong kind of value");
                }
                if (entry.list.isEmpty()) {
                    continue;
                }
                byte[] value = op.type == Type.LPOP ? entry.list.remove(0) : entry.list.remove(entry.list.size() - 1);
                engine.store.markModified(op.db, key);
                engine.store.removeEntryIfEmpty(op.db, key, entry);
                return RespValue.array(RespValue.bulk(key), RespValue.bulk(value));
            }
            if (!RedisStore.ZSET.equals(entry.type)) {
                return RespValue.error("WRONGTYPE Operation against a key holding the wrong kind of value");
            }
            if (entry.zset.isEmpty()) {
                continue;
            }
            var sorted = RedisEngine.sortedZset(entry.zset);
            Map.Entry<String, Double> picked = op.type == Type.ZMIN ? sorted.get(0) : sorted.get(sorted.size() - 1);
            entry.zset.remove(picked.getKey());
            engine.store.markModified(op.db, key);
            engine.store.removeEntryIfEmpty(op.db, key, entry);
            return RespValue.array(RespValue.bulk(key), RespValue.bulk(picked.getKey()), RespValue.doubleValue(picked.getValue()));
        }
        return null;
    }

    private RespValue tryMove(BlockOp op) {
        String srcKey = op.keys.get(0);
        RedisStore.Entry src = engine.store.get(op.db, srcKey);
        if (src == null) {
            return null;
        }
        if (!RedisStore.LIST.equals(src.type)) {
            return RespValue.error("WRONGTYPE Operation against a key holding the wrong kind of value");
        }
        if (src.list.isEmpty()) {
            return null;
        }
        RedisStore.Entry dst = engine.store.get(op.db, op.dstKey);
        if (dst != null && !RedisStore.LIST.equals(dst.type)) {
            return RespValue.error("WRONGTYPE Operation against a key holding the wrong kind of value");
        }
        byte[] value = op.fromLeft ? src.list.remove(0) : src.list.remove(src.list.size() - 1);
        engine.store.markModified(op.db, srcKey);
        engine.store.removeEntryIfEmpty(op.db, srcKey, src);
        if (dst == null) {
            dst = engine.store.getOrCreate(op.db, op.dstKey, RedisStore.LIST);
            dst.list = new ArrayList<>();
        }
        if (dst.list == null) {
            dst.list = new ArrayList<>();
        }
        if (op.toLeft) {
            dst.list.add(0, value);
        } else {
            dst.list.add(value);
        }
        engine.store.markModified(op.db, op.dstKey);
        // The destination may unblock another waiter.
        signalKey(op.db, op.dstKey);
        return RespValue.bulk(value);
    }

    private static String waitKey(int db, String key) {
        return db + "\u0000" + key;
    }
}