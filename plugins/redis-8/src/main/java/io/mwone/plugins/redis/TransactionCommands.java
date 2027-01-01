package io.mwone.plugins.redis;

import java.util.ArrayList;
import java.util.List;

/**
 * MULTI / EXEC / DISCARD / WATCH / UNWATCH with optimistic locking (per-key and per-db
 * flush versions).
 */
final class TransactionCommands {

    private TransactionCommands() {
    }

    static RespValue handle(Cmd c) {
        switch (c.cmd()) {
            case "MULTI":
                if (c.conn.inMulti) {
                    return c.error("ERR MULTI calls can not be nested");
                }
                c.conn.inMulti = true;
                c.conn.multiAborted = false;
                c.conn.multiQueue = new ArrayList<>();
                return c.ok();
            case "DISCARD":
                if (!c.conn.inMulti) {
                    return c.error("ERR DISCARD without MULTI");
                }
                clearTransaction(c.conn);
                return c.ok();
            case "WATCH": {
                if (c.conn.inMulti) {
                    return c.error("ERR WATCH inside MULTI is not allowed");
                }
                if (c.size() < 2) {
                    return c.wrongArity();
                }
                int db = c.db();
                c.conn.watchedDb = db;
                c.conn.watchedFlush = c.engine.store.flushVersion(db);
                for (int i = 1; i < c.size(); i++) {
                    String key = c.arg(i);
                    c.conn.watched.put(db + "\u0000" + key, c.engine.store.keyVersion(db, key));
                }
                return c.ok();
            }
            case "UNWATCH":
                clearWatches(c.conn);
                return c.ok();
            case "EXEC":
                return exec(c);
            default:
                return null;
        }
    }

    private static RespValue exec(Cmd c) {
        RedisConnection conn = c.conn;
        if (!conn.inMulti) {
            return c.error("ERR EXEC without MULTI");
        }
        List<List<String>> queue = conn.multiQueue == null ? List.of() : conn.multiQueue;
        boolean aborted = conn.multiAborted;
        boolean dirty = false;
        if (!conn.watched.isEmpty()) {
            int db = conn.watchedDb;
            if (conn.watchedFlush != c.engine.store.flushVersion(db)) {
                dirty = true;
            } else {
                for (var entry : conn.watched.entrySet()) {
                    if (c.engine.store.keyVersion(db, entry.getKey().substring(entry.getKey().indexOf('\u0000') + 1))
                            != entry.getValue()) {
                        dirty = true;
                        break;
                    }
                }
            }
        }
        clearTransaction(conn);
        clearWatches(conn);
        if (aborted) {
            return c.error("EXECABORT Transaction discarded because of previous errors.");
        }
        if (dirty) {
            return RespValue.nullArray();
        }
        List<RespValue> replies = new ArrayList<>(queue.size());
        for (List<String> queued : queue) {
            RespValue reply = c.engine.execute(conn, c.node, queued);
            replies.add(reply == null ? RespValue.error("ERR Command not allowed inside MULTI") : reply);
        }
        return RespValue.array(replies);
    }

    private static void clearTransaction(RedisConnection conn) {
        conn.inMulti = false;
        conn.multiAborted = false;
        conn.multiQueue = null;
    }

    private static void clearWatches(RedisConnection conn) {
        conn.watched.clear();
        conn.watchedFlush = 0;
    }
}