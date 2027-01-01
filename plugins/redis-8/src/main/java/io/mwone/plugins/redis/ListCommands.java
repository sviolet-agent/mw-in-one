package io.mwone.plugins.redis;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * List commands and blocking list commands (BLPOP/BRPOP/BLMOVE/BRPOPLPUSH).
 */
final class ListCommands {

    private ListCommands() {
    }

    static RespValue handle(Cmd c) {
        switch (c.cmd()) {
            case "LPUSH":
                return push(c, true, false);
            case "RPUSH":
                return push(c, false, false);
            case "LPUSHX":
                return push(c, true, true);
            case "RPUSHX":
                return push(c, false, true);
            case "LPOP":
                return pop(c, true);
            case "RPOP":
                return pop(c, false);
            case "LLEN":
                return llen(c);
            case "LRANGE":
                return lrange(c);
            case "LINDEX":
                return lindex(c);
            case "LSET":
                return lset(c);
            case "LREM":
                return lrem(c);
            case "LTRIM":
                return ltrim(c);
            case "LINSERT":
                return linsert(c);
            case "LMOVE":
            case "RPOPLPUSH":
                return lmove(c);
            case "BLPOP":
                return blockingPop(c, true);
            case "BRPOP":
                return blockingPop(c, false);
            case "BLMOVE":
                return blockingMove(c, true);
            case "BRPOPLPUSH":
                return blockingMove(c, false);
            default:
                return null;
        }
    }

    private static RespValue push(Cmd c, boolean left, boolean onlyIfExists) {
        if (c.size() < 3) {
            return c.wrongArity();
        }
        String key = c.arg(1);
        RedisStore.Entry existing = c.engine.store.get(c.db(), key);
        if (existing != null && !RedisStore.LIST.equals(existing.type)) {
            return c.wrongType();
        }
        if (existing == null && onlyIfExists) {
            return RespValue.integer(0);
        }
        RedisStore.Entry entry = existing;
        if (entry == null) {
            entry = c.engine.store.getOrCreate(c.db(), key, RedisStore.LIST);
            entry.list = new ArrayList<>();
        }
        if (entry.list == null) {
            entry.list = new ArrayList<>();
        }
        for (int i = 2; i < c.size(); i++) {
            byte[] value = c.bytesAt(i);
            if (left) {
                entry.list.add(0, value);
            } else {
                entry.list.add(value);
            }
        }
        c.engine.store.markModified(c.db(), key);
        int length = entry.list.size();
        c.engine.signalKey(c.db(), key);
        return RespValue.integer(length);
    }

    private static RespValue pop(Cmd c, boolean left) {
        if (c.size() != 2 && c.size() != 3) {
            return c.wrongArity();
        }
        Integer count = null;
        if (c.size() == 3) {
            count = c.intArg(2);
            if (count == null) {
                return c.error("ERR value is out of range, must be positive");
            }
            if (count < 0) {
                return c.error("ERR value is out of range, must be positive");
            }
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), c.arg(1));
        if (entry != null && !RedisStore.LIST.equals(entry.type)) {
            return c.wrongType();
        }
        if (entry == null || entry.list == null || entry.list.isEmpty()) {
            return count == null ? RespValue.nullBulk() : RespValue.nullArray();
        }
        if (count != null) {
            if (count == 0) {
                return RespValue.array();
            }
            int take = Math.min(count, entry.list.size());
            List<RespValue> popped = new ArrayList<>(take);
            for (int i = 0; i < take; i++) {
                popped.add(RespValue.bulk(left ? entry.list.remove(0) : entry.list.remove(entry.list.size() - 1)));
            }
            c.engine.store.markModified(c.db(), c.arg(1));
            c.engine.store.removeEntryIfEmpty(c.db(), c.arg(1), entry);
            return RespValue.array(popped);
        }
        byte[] value = left ? entry.list.remove(0) : entry.list.remove(entry.list.size() - 1);
        c.engine.store.markModified(c.db(), c.arg(1));
        c.engine.store.removeEntryIfEmpty(c.db(), c.arg(1), entry);
        return RespValue.bulk(value);
    }

    private static RespValue llen(Cmd c) {
        if (c.size() != 2) {
            return c.wrongArity();
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), c.arg(1));
        if (entry == null) {
            return RespValue.integer(0);
        }
        if (!RedisStore.LIST.equals(entry.type)) {
            return c.wrongType();
        }
        return RespValue.integer(entry.list == null ? 0 : entry.list.size());
    }

    private static RespValue lrange(Cmd c) {
        if (c.size() != 4) {
            return c.wrongArity();
        }
        Long startValue = c.longArg(2);
        Long stopValue = c.longArg(3);
        if (startValue == null || stopValue == null) {
            return c.notInteger();
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), c.arg(1));
        if (entry == null) {
            return RespValue.array();
        }
        if (!RedisStore.LIST.equals(entry.type)) {
            return c.wrongType();
        }
        int size = entry.list.size();
        int start = normalize(startValue, size);
        int stop = normalize(stopValue, size);
        if (start < 0) {
            start = 0;
        }
        if (stop >= size) {
            stop = size - 1;
        }
        List<RespValue> result = new ArrayList<>();
        if (start <= stop && start < size) {
            for (int i = start; i <= stop; i++) {
                result.add(RespValue.bulk(entry.list.get(i)));
            }
        }
        return RespValue.array(result);
    }

    private static RespValue lindex(Cmd c) {
        if (c.size() != 3) {
            return c.wrongArity();
        }
        Long indexValue = c.longArg(2);
        if (indexValue == null) {
            return c.notInteger();
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), c.arg(1));
        if (entry == null) {
            return RespValue.nullBulk();
        }
        if (!RedisStore.LIST.equals(entry.type)) {
            return c.wrongType();
        }
        int index = normalize(indexValue, entry.list.size());
        if (index < 0 || index >= entry.list.size()) {
            return RespValue.nullBulk();
        }
        return RespValue.bulk(entry.list.get(index));
    }

    private static RespValue lset(Cmd c) {
        if (c.size() != 4) {
            return c.wrongArity();
        }
        Long indexValue = c.longArg(2);
        if (indexValue == null) {
            return c.notInteger();
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), c.arg(1));
        if (entry == null) {
            return c.error("ERR no such key");
        }
        if (!RedisStore.LIST.equals(entry.type)) {
            return c.wrongType();
        }
        int index = normalize(indexValue, entry.list.size());
        if (index < 0 || index >= entry.list.size()) {
            return c.error("ERR index out of range");
        }
        entry.list.set(index, c.bytesAt(3));
        c.engine.store.markModified(c.db(), c.arg(1));
        return c.ok();
    }

    private static RespValue lrem(Cmd c) {
        if (c.size() != 4) {
            return c.wrongArity();
        }
        Long count = c.longArg(2);
        if (count == null) {
            return c.notInteger();
        }
        String key = c.arg(1);
        RedisStore.Entry entry = c.engine.store.get(c.db(), key);
        if (entry == null) {
            return RespValue.integer(0);
        }
        if (!RedisStore.LIST.equals(entry.type)) {
            return c.wrongType();
        }
        byte[] target = c.bytesAt(3);
        long removed = 0;
        if (count >= 0) {
            int limit = count == 0 ? Integer.MAX_VALUE : (int) Math.min(count, Integer.MAX_VALUE);
            var iterator = entry.list.iterator();
            while (iterator.hasNext() && removed < limit) {
                if (java.util.Arrays.equals(iterator.next(), target)) {
                    iterator.remove();
                    removed++;
                }
            }
        } else {
            long limit = -count;
            for (int i = entry.list.size() - 1; i >= 0 && removed < limit; i--) {
                if (java.util.Arrays.equals(entry.list.get(i), target)) {
                    entry.list.remove(i);
                    removed++;
                }
            }
        }
        if (removed > 0) {
            c.engine.store.markModified(c.db(), key);
            c.engine.store.removeEntryIfEmpty(c.db(), key, entry);
        }
        return RespValue.integer(removed);
    }

    private static RespValue ltrim(Cmd c) {
        if (c.size() != 4) {
            return c.wrongArity();
        }
        Long startValue = c.longArg(2);
        Long stopValue = c.longArg(3);
        if (startValue == null || stopValue == null) {
            return c.notInteger();
        }
        String key = c.arg(1);
        RedisStore.Entry entry = c.engine.store.get(c.db(), key);
        if (entry == null) {
            return c.ok();
        }
        if (!RedisStore.LIST.equals(entry.type)) {
            return c.wrongType();
        }
        int size = entry.list.size();
        int start = normalize(startValue, size);
        int stop = normalize(stopValue, size);
        if (start < 0) {
            start = 0;
        }
        if (stop >= size) {
            stop = size - 1;
        }
        if (start > stop || start >= size || stop < 0) {
            c.engine.store.remove(c.db(), key);
            return c.ok();
        }
        List<byte[]> kept = new ArrayList<>(entry.list.subList(start, stop + 1));
        entry.list.clear();
        entry.list.addAll(kept);
        c.engine.store.markModified(c.db(), key);
        c.engine.store.removeEntryIfEmpty(c.db(), key, entry);
        return c.ok();
    }

    private static RespValue linsert(Cmd c) {
        if (c.size() != 5) {
            return c.wrongArity();
        }
        String where = c.arg(2).toUpperCase(Locale.ROOT);
        boolean before;
        if ("BEFORE".equals(where)) {
            before = true;
        } else if ("AFTER".equals(where)) {
            before = false;
        } else {
            return c.syntaxError();
        }
        String key = c.arg(1);
        RedisStore.Entry entry = c.engine.store.get(c.db(), key);
        if (entry == null) {
            return RespValue.integer(0);
        }
        if (!RedisStore.LIST.equals(entry.type)) {
            return c.wrongType();
        }
        byte[] pivot = c.bytesAt(3);
        byte[] value = c.bytesAt(4);
        int index = -1;
        for (int i = 0; i < entry.list.size(); i++) {
            if (java.util.Arrays.equals(entry.list.get(i), pivot)) {
                index = i;
                break;
            }
        }
        if (index < 0) {
            return RespValue.integer(-1);
        }
        entry.list.add(before ? index : index + 1, value);
        c.engine.store.markModified(c.db(), key);
        return RespValue.integer(entry.list.size());
    }

    private static RespValue lmove(Cmd c) {
        boolean legacy = "RPOPLPUSH".equals(c.cmd());
        String srcKey;
        String dstKey;
        boolean fromLeft;
        boolean toLeft;
        if (legacy) {
            if (c.size() != 3) {
                return c.wrongArity();
            }
            srcKey = c.arg(1);
            dstKey = c.arg(2);
            fromLeft = false;
            toLeft = true;
        } else {
            if (c.size() != 5) {
                return c.wrongArity();
            }
            srcKey = c.arg(1);
            dstKey = c.arg(2);
            String from = c.arg(3).toUpperCase(Locale.ROOT);
            String to = c.arg(4).toUpperCase(Locale.ROOT);
            if (!"LEFT".equals(from) && !"RIGHT".equals(from) || !"LEFT".equals(to) && !"RIGHT".equals(to)) {
                return c.syntaxError();
            }
            fromLeft = "LEFT".equals(from);
            toLeft = "LEFT".equals(to);
        }
        return moveNow(c, srcKey, dstKey, fromLeft, toLeft);
    }

    private static RespValue moveNow(Cmd c, String srcKey, String dstKey, boolean fromLeft, boolean toLeft) {
        RedisStore.Entry src = c.engine.store.get(c.db(), srcKey);
        if (src != null && !RedisStore.LIST.equals(src.type)) {
            return c.wrongType();
        }
        RedisStore.Entry dst = c.engine.store.get(c.db(), dstKey);
        if (dst != null && !RedisStore.LIST.equals(dst.type)) {
            return c.wrongType();
        }
        if (src == null || src.list == null || src.list.isEmpty()) {
            return RespValue.nullBulk();
        }
        byte[] value = fromLeft ? src.list.remove(0) : src.list.remove(src.list.size() - 1);
        c.engine.store.markModified(c.db(), srcKey);
        if (srcKey.equals(dstKey)) {
            dst = src;
        }
        if (dst == null) {
            dst = c.engine.store.getOrCreate(c.db(), dstKey, RedisStore.LIST);
            dst.list = new ArrayList<>();
        }
        if (dst.list == null) {
            dst.list = new ArrayList<>();
        }
        if (toLeft) {
            dst.list.add(0, value);
        } else {
            dst.list.add(value);
        }
        c.engine.store.markModified(c.db(), dstKey);
        c.engine.store.removeEntryIfEmpty(c.db(), srcKey, src);
        c.engine.signalKey(c.db(), dstKey);
        return RespValue.bulk(value);
    }

    private static RespValue blockingPop(Cmd c, boolean left) {
        if (c.size() < 3) {
            return c.wrongArity();
        }
        List<String> keys = new ArrayList<>();
        for (int i = 1; i < c.size() - 1; i++) {
            keys.add(c.arg(i));
        }
        Long timeoutMs = parseTimeout(c, c.arg(c.size() - 1));
        if (timeoutMs == null) {
            return c.error("ERR timeout is not a float or out of range");
        }
        if (timeoutMs < 0) {
            return c.error("ERR timeout is negative");
        }
        BlockingManager.BlockOp op = new BlockingManager.BlockOp(c.conn, c.db(), keys,
                left ? BlockingManager.Type.LPOP : BlockingManager.Type.RPOP, null, left, false, timeoutMs);
        RespValue immediate = c.engine.blocking.tryImmediate(op);
        if (immediate != null) {
            return immediate;
        }
        c.engine.blocking.register(op);
        return RespValue.noReply();
    }

    private static RespValue blockingMove(Cmd c, boolean blMove) {
        String srcKey;
        String dstKey;
        boolean fromLeft;
        boolean toLeft;
        String timeoutArg;
        if (blMove) {
            if (c.size() != 6) {
                return c.wrongArity();
            }
            srcKey = c.arg(1);
            dstKey = c.arg(2);
            String from = c.arg(3).toUpperCase(Locale.ROOT);
            String to = c.arg(4).toUpperCase(Locale.ROOT);
            if (!"LEFT".equals(from) && !"RIGHT".equals(from) || !"LEFT".equals(to) && !"RIGHT".equals(to)) {
                return c.syntaxError();
            }
            fromLeft = "LEFT".equals(from);
            toLeft = "LEFT".equals(to);
            timeoutArg = c.arg(5);
        } else {
            if (c.size() != 4) {
                return c.wrongArity();
            }
            srcKey = c.arg(1);
            dstKey = c.arg(2);
            fromLeft = false;
            toLeft = true;
            timeoutArg = c.arg(3);
        }
        Long timeoutMs = parseTimeout(c, timeoutArg);
        if (timeoutMs == null) {
            return c.error("ERR timeout is not a float or out of range");
        }
        if (timeoutMs < 0) {
            return c.error("ERR timeout is negative");
        }
        BlockingManager.BlockOp op = new BlockingManager.BlockOp(c.conn, c.db(), List.of(srcKey),
                BlockingManager.Type.MOVE, dstKey, fromLeft, toLeft, timeoutMs);
        RespValue immediate = c.engine.blocking.tryImmediate(op);
        if (immediate != null) {
            return immediate;
        }
        c.engine.blocking.register(op);
        return RespValue.noReply();
    }

    private static Long parseTimeout(Cmd c, String value) {
        Double seconds = RedisKeyUtil.toDouble(value);
        if (seconds == null || Double.isNaN(seconds) || seconds < 0) {
            return null;
        }
        if (seconds == 0) {
            return 0L;
        }
        double millis = seconds * 1000.0;
        if (millis >= Long.MAX_VALUE / 2) {
            return Long.MAX_VALUE / 2;
        }
        return Math.max(1L, Math.round(millis));
    }

    private static int normalize(long index, int size) {
        if (index < 0) {
            return (int) Math.max(-1, size + index);
        }
        if (index > Integer.MAX_VALUE) {
            return Integer.MAX_VALUE;
        }
        return (int) index;
    }
}
