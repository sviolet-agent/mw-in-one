package io.mwone.plugins.redis;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Hash commands.
 */
final class HashCommands {

    private HashCommands() {
    }

    static RespValue handle(Cmd c) {
        switch (c.cmd()) {
            case "HSET", "HMSET":
                return hset(c);
            case "HSETNX":
                return hsetnx(c);
            case "HGET":
                return hget(c);
            case "HMGET":
                return hmget(c);
            case "HGETALL":
                return hgetall(c);
            case "HDEL":
                return hdel(c);
            case "HEXISTS":
                return hexists(c);
            case "HLEN":
                return hlen(c);
            case "HKEYS":
                return hkeys(c, true);
            case "HVALS":
                return hkeys(c, false);
            case "HINCRBY":
                return hincrby(c);
            case "HINCRBYFLOAT":
                return hincrbyfloat(c);
            case "HSCAN":
                return hscan(c);
            case "HRANDFIELD":
                return hrandfield(c);
            default:
                return null;
        }
    }

    private static RedisStore.Entry hash(Cmd c, String key, boolean create) {
        RedisStore.Entry entry = c.engine.store.get(c.db(), key);
        if (entry != null) {
            return RedisStore.HASH.equals(entry.type) ? entry : null;
        }
        if (!create) {
            return null;
        }
        entry = c.engine.store.getOrCreate(c.db(), key, RedisStore.HASH);
        entry.hash = new LinkedHashMap<>();
        return entry;
    }

    private static RespValue hset(Cmd c) {
        if (c.size() < 4 || (c.size() - 2) % 2 != 0) {
            return c.wrongArity();
        }
        String key = c.arg(1);
        RedisStore.Entry existing = c.engine.store.get(c.db(), key);
        if (existing != null && !RedisStore.HASH.equals(existing.type)) {
            return c.wrongType();
        }
        RedisStore.Entry entry = hash(c, key, true);
        long added = 0;
        for (int i = 2; i < c.size(); i += 2) {
            String field = c.arg(i);
            byte[] value = c.bytesAt(i + 1);
            if (entry.hash.put(field, value) == null) {
                added++;
            }
        }
        c.engine.store.markModified(c.db(), key);
        return "HMSET".equals(c.cmd()) ? c.ok() : RespValue.integer(added);
    }

    private static RespValue hsetnx(Cmd c) {
        if (c.size() != 4) {
            return c.wrongArity();
        }
        String key = c.arg(1);
        RedisStore.Entry existing = c.engine.store.get(c.db(), key);
        if (existing != null && !RedisStore.HASH.equals(existing.type)) {
            return c.wrongType();
        }
        RedisStore.Entry entry = hash(c, key, true);
        if (entry.hash.containsKey(c.arg(2))) {
            return RespValue.integer(0);
        }
        entry.hash.put(c.arg(2), c.bytesAt(3));
        c.engine.store.markModified(c.db(), key);
        return RespValue.integer(1);
    }

    private static RespValue hget(Cmd c) {
        if (c.size() != 3) {
            return c.wrongArity();
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), c.arg(1));
        if (entry == null) {
            return RespValue.nullBulk();
        }
        if (!RedisStore.HASH.equals(entry.type)) {
            return c.wrongType();
        }
        return RespValue.bulkOrNull(entry.hash.get(c.arg(2)));
    }

    private static RespValue hmget(Cmd c) {
        if (c.size() < 3) {
            return c.wrongArity();
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), c.arg(1));
        if (entry != null && !RedisStore.HASH.equals(entry.type)) {
            return c.wrongType();
        }
        List<RespValue> values = new ArrayList<>();
        for (int i = 2; i < c.size(); i++) {
            values.add(entry == null ? RespValue.nullBulk() : RespValue.bulkOrNull(entry.hash.get(c.arg(i))));
        }
        return RespValue.array(values);
    }

    private static RespValue hgetall(Cmd c) {
        if (c.size() != 2) {
            return c.wrongArity();
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), c.arg(1));
        if (entry == null) {
            return RespValue.map(new LinkedHashMap<>());
        }
        if (!RedisStore.HASH.equals(entry.type)) {
            return c.wrongType();
        }
        Map<String, RespValue> result = new LinkedHashMap<>();
        for (var e : entry.hash.entrySet()) {
            result.put(e.getKey(), RespValue.bulk(e.getValue()));
        }
        return RespValue.map(result);
    }

    private static RespValue hdel(Cmd c) {
        if (c.size() < 3) {
            return c.wrongArity();
        }
        String key = c.arg(1);
        RedisStore.Entry entry = c.engine.store.get(c.db(), key);
        if (entry == null) {
            return RespValue.integer(0);
        }
        if (!RedisStore.HASH.equals(entry.type)) {
            return c.wrongType();
        }
        long removed = 0;
        for (int i = 2; i < c.size(); i++) {
            if (entry.hash.remove(c.arg(i)) != null) {
                removed++;
            }
        }
        if (removed > 0) {
            c.engine.store.markModified(c.db(), key);
            c.engine.store.removeEntryIfEmpty(c.db(), key, entry);
        }
        return RespValue.integer(removed);
    }

    private static RespValue hexists(Cmd c) {
        if (c.size() != 3) {
            return c.wrongArity();
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), c.arg(1));
        if (entry == null) {
            return RespValue.integer(0);
        }
        if (!RedisStore.HASH.equals(entry.type)) {
            return c.wrongType();
        }
        return RespValue.integer(entry.hash.containsKey(c.arg(2)) ? 1 : 0);
    }

    private static RespValue hlen(Cmd c) {
        if (c.size() != 2) {
            return c.wrongArity();
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), c.arg(1));
        if (entry == null) {
            return RespValue.integer(0);
        }
        if (!RedisStore.HASH.equals(entry.type)) {
            return c.wrongType();
        }
        return RespValue.integer(entry.hash.size());
    }

    private static RespValue hkeys(Cmd c, boolean fields) {
        if (c.size() != 2) {
            return c.wrongArity();
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), c.arg(1));
        if (entry == null) {
            return RespValue.array();
        }
        if (!RedisStore.HASH.equals(entry.type)) {
            return c.wrongType();
        }
        List<RespValue> values = new ArrayList<>();
        for (var e : entry.hash.entrySet()) {
            values.add(fields ? RespValue.bulk(e.getKey()) : RespValue.bulk(e.getValue()));
        }
        return RespValue.array(values);
    }

    private static RespValue hincrby(Cmd c) {
        if (c.size() != 4) {
            return c.wrongArity();
        }
        Long increment = c.longArg(3);
        if (increment == null) {
            return c.notInteger();
        }
        String key = c.arg(1);
        String field = c.arg(2);
        RedisStore.Entry entry = c.engine.store.get(c.db(), key);
        if (entry != null && !RedisStore.HASH.equals(entry.type)) {
            return c.wrongType();
        }
        byte[] current = entry == null ? null : entry.hash.get(field);
        long value = 0;
        if (current != null) {
            Long parsed = RedisKeyUtil.toLong(RedisKeyUtil.str(current));
            if (parsed == null) {
                return c.error("ERR hash value is not an integer");
            }
            value = parsed;
        }
        long next;
        try {
            next = Math.addExact(value, increment);
        } catch (ArithmeticException e) {
            return c.error("ERR increment or decrement would overflow");
        }
        if (entry == null) {
            entry = hash(c, key, true);
        }
        entry.hash.put(field, Long.toString(next).getBytes(StandardCharsets.US_ASCII));
        c.engine.store.markModified(c.db(), key);
        return RespValue.integer(next);
    }

    private static RespValue hincrbyfloat(Cmd c) {
        if (c.size() != 4) {
            return c.wrongArity();
        }
        Double increment = RedisKeyUtil.toDouble(c.arg(3));
        if (increment == null) {
            return c.notFloat();
        }
        String key = c.arg(1);
        String field = c.arg(2);
        RedisStore.Entry entry = c.engine.store.get(c.db(), key);
        if (entry != null && !RedisStore.HASH.equals(entry.type)) {
            return c.wrongType();
        }
        byte[] current = entry == null ? null : entry.hash.get(field);
        double value = 0;
        if (current != null) {
            try {
                value = Double.parseDouble(RedisKeyUtil.str(current));
            } catch (NumberFormatException e) {
                return c.error("ERR hash value is not a float");
            }
        }
        double result = value + increment;
        if (Double.isNaN(result) || Double.isInfinite(result)) {
            return c.error("ERR increment would produce NaN or Infinity");
        }
        String formatted = RedisKeyUtil.formatDouble(result);
        if (entry == null) {
            entry = hash(c, key, true);
        }
        entry.hash.put(field, formatted.getBytes(StandardCharsets.ISO_8859_1));
        c.engine.store.markModified(c.db(), key);
        return RespValue.bulk(formatted);
    }

    private static RespValue hscan(Cmd c) {
        if (c.size() < 3) {
            return c.wrongArity();
        }
        Long cursorValue = c.longArg(2);
        if (cursorValue == null || cursorValue < 0) {
            return c.error("ERR invalid cursor");
        }
        String match = null;
        int count = 10;
        for (int i = 3; i < c.size(); i++) {
            String option = c.arg(i).toUpperCase(Locale.ROOT);
            switch (option) {
                case "MATCH" -> {
                    if (i + 1 >= c.size()) {
                        return c.syntaxError();
                    }
                    match = c.arg(++i);
                }
                case "COUNT" -> {
                    if (i + 1 >= c.size()) {
                        return c.syntaxError();
                    }
                    Integer parsed = c.intArg(++i);
                    if (parsed == null || parsed <= 0) {
                        return c.notInteger();
                    }
                    count = parsed;
                }
                default -> {
                    return c.syntaxError();
                }
            }
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), c.arg(1));
        if (entry != null && !RedisStore.HASH.equals(entry.type)) {
            return c.wrongType();
        }
        List<String> fields = entry == null ? List.of() : new ArrayList<>(entry.hash.keySet());
        int start = (int) Math.min(cursorValue, fields.size());
        int scanned = 0;
        List<RespValue> result = new ArrayList<>();
        while (start + scanned < fields.size() && scanned < count) {
            String field = fields.get(start + scanned);
            scanned++;
            if (match != null && !RedisKeyUtil.globMatch(match, field)) {
                continue;
            }
            result.add(RespValue.bulk(field));
            result.add(RespValue.bulk(entry.hash.get(field)));
        }
        long next = start + scanned >= fields.size() ? 0 : start + scanned;
        return RespValue.array(RespValue.bulk(String.valueOf(next)), RespValue.array(result));
    }

    private static RespValue hrandfield(Cmd c) {
        if (c.size() < 2 || c.size() > 4) {
            return c.wrongArity();
        }
        boolean withValues = c.size() == 4 && "WITHVALUES".equalsIgnoreCase(c.arg(3));
        if (c.size() == 4 && !withValues) {
            return c.syntaxError();
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), c.arg(1));
        if (entry != null && !RedisStore.HASH.equals(entry.type)) {
            return c.wrongType();
        }
        List<Map.Entry<String, byte[]>> fields = entry == null ? List.of() : new ArrayList<>(entry.hash.entrySet());
        if (c.size() == 2) {
            if (fields.isEmpty()) {
                return RespValue.nullBulk();
            }
            return RespValue.bulk(fields.get(ThreadLocalRandom.current().nextInt(fields.size())).getKey());
        }
        Integer count = c.intArg(2);
        if (count == null) {
            return c.notInteger();
        }
        if (count == 0 || fields.isEmpty()) {
            return RespValue.array();
        }
        List<Map.Entry<String, byte[]>> picked = new ArrayList<>();
        if (count > 0) {
            List<Map.Entry<String, byte[]>> copy = new ArrayList<>(fields);
            int take = Math.min(count, copy.size());
            for (int i = 0; i < take; i++) {
                picked.add(copy.remove(ThreadLocalRandom.current().nextInt(copy.size())));
            }
        } else {
            for (int i = 0; i < -count; i++) {
                picked.add(fields.get(ThreadLocalRandom.current().nextInt(fields.size())));
            }
        }
        if (!withValues) {
            List<RespValue> out = new ArrayList<>();
            for (var e : picked) {
                out.add(RespValue.bulk(e.getKey()));
            }
            return RespValue.array(out);
        }
        List<RespValue> out = new ArrayList<>();
        if (c.conn.protocol >= 3) {
            for (var e : picked) {
                out.add(RespValue.array(RespValue.bulk(e.getKey()), RespValue.bulk(e.getValue())));
            }
        } else {
            for (var e : picked) {
                out.add(RespValue.bulk(e.getKey()));
                out.add(RespValue.bulk(e.getValue()));
            }
        }
        return RespValue.array(out);
    }
}
