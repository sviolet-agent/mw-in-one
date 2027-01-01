package io.mwone.plugins.redis;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Key-space commands: existence, TTL/expiry, TYPE, KEYS/SCAN/RANDOMKEY and rename.
 */
final class KeyCommands {

    private KeyCommands() {
    }

    static RespValue handle(Cmd c) {
        switch (c.cmd()) {
            case "DEL":
            case "UNLINK":
                return del(c);
            case "EXISTS":
                return exists(c);
            case "TOUCH":
                return touch(c);
            case "EXPIRE":
                return expire(c, false, false);
            case "PEXPIRE":
                return expire(c, true, false);
            case "EXPIREAT":
                return expire(c, false, true);
            case "PEXPIREAT":
                return expire(c, true, true);
            case "TTL":
                return ttl(c, false);
            case "PTTL":
                return ttl(c, true);
            case "PERSIST":
                return persist(c);
            case "EXPIRETIME":
                return expireTime(c, false);
            case "PEXPIRETIME":
                return expireTime(c, true);
            case "TYPE":
                return type(c);
            case "KEYS":
                return keys(c);
            case "SCAN":
                return scan(c);
            case "RANDOMKEY":
                return randomKey(c);
            case "RENAME":
                return rename(c, false);
            case "RENAMENX":
                return rename(c, true);
            default:
                return null;
        }
    }

    private static RespValue del(Cmd c) {
        if (c.size() < 2) {
            return c.wrongArity();
        }
        long removed = 0;
        for (int i = 1; i < c.size(); i++) {
            String key = c.arg(i);
            if (c.engine.store.get(c.db(), key) != null && c.engine.store.remove(c.db(), key)) {
                removed++;
            }
        }
        return RespValue.integer(removed);
    }

    private static RespValue exists(Cmd c) {
        if (c.size() < 2) {
            return c.wrongArity();
        }
        long count = 0;
        for (int i = 1; i < c.size(); i++) {
            if (c.engine.store.get(c.db(), c.arg(i)) != null) {
                count++;
            }
        }
        return RespValue.integer(count);
    }

    private static RespValue touch(Cmd c) {
        if (c.size() < 2) {
            return c.wrongArity();
        }
        long count = 0;
        for (int i = 1; i < c.size(); i++) {
            if (c.engine.store.get(c.db(), c.arg(i)) != null) {
                count++;
            }
        }
        return RespValue.integer(count);
    }

    private static RespValue expire(Cmd c, boolean millis, boolean absolute) {
        if (c.size() < 3 || c.size() > 4) {
            return c.wrongArity();
        }
        Long value = c.longArg(2);
        if (value == null) {
            return c.notInteger();
        }
        String option = c.size() == 4 ? c.arg(3).toUpperCase(Locale.ROOT) : null;
        if (option != null && !"NX".equals(option) && !"XX".equals(option) && !"GT".equals(option) && !"LT".equals(option)) {
            return c.syntaxError();
        }
        String key = c.arg(1);
        RedisStore.Entry entry = c.engine.store.get(c.db(), key);
        if (entry == null) {
            return RespValue.integer(0);
        }
        long now = System.currentTimeMillis();
        long expireAt;
        try {
            long delta = millis ? value : Math.multiplyExact(value, 1000L);
            expireAt = absolute ? delta : Math.addExact(now, delta);
        } catch (ArithmeticException e) {
            return c.error("ERR invalid expire time in '" + c.cmd().toLowerCase(Locale.ROOT) + "' command");
        }
        if (option != null) {
            boolean hasExpire = entry.expireAt > 0;
            switch (option) {
                case "NX" -> {
                    if (hasExpire) {
                        return RespValue.integer(0);
                    }
                }
                case "XX" -> {
                    if (!hasExpire) {
                        return RespValue.integer(0);
                    }
                }
                case "GT" -> {
                    if (!hasExpire || expireAt <= entry.expireAt) {
                        return RespValue.integer(0);
                    }
                }
                case "LT" -> {
                    if (hasExpire && expireAt >= entry.expireAt) {
                        return RespValue.integer(0);
                    }
                }
                default -> {
                }
            }
        }
        if (expireAt <= now) {
            c.engine.store.remove(c.db(), key);
        } else {
            c.engine.store.setExpire(c.db(), key, entry, expireAt);
        }
        return RespValue.integer(1);
    }

    private static RespValue ttl(Cmd c, boolean millis) {
        if (c.size() != 2) {
            return c.wrongArity();
        }
        String key = c.arg(1);
        RedisStore.Entry entry = c.engine.store.get(c.db(), key);
        if (entry == null) {
            return RespValue.integer(-2);
        }
        long ttl = c.engine.store.ttlMs(c.db(), entry);
        if (ttl < 0) {
            return RespValue.integer(-1);
        }
        return RespValue.integer(millis ? ttl : (ttl + 500) / 1000);
    }

    private static RespValue persist(Cmd c) {
        if (c.size() != 2) {
            return c.wrongArity();
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), c.arg(1));
        if (entry == null || entry.expireAt == 0) {
            return RespValue.integer(0);
        }
        c.engine.store.persist(c.db(), c.arg(1), entry);
        return RespValue.integer(1);
    }

    private static RespValue expireTime(Cmd c, boolean millis) {
        if (c.size() != 2) {
            return c.wrongArity();
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), c.arg(1));
        if (entry == null) {
            return RespValue.integer(-2);
        }
        if (entry.expireAt <= 0) {
            return RespValue.integer(-1);
        }
        return RespValue.integer(millis ? entry.expireAt : entry.expireAt / 1000);
    }

    private static RespValue type(Cmd c) {
        if (c.size() != 2) {
            return c.wrongArity();
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), c.arg(1));
        return RespValue.simple(entry == null ? "none" : entry.type);
    }

    private static RespValue keys(Cmd c) {
        if (c.size() != 2) {
            return c.wrongArity();
        }
        String pattern = c.arg(1);
        List<RespValue> matches = new ArrayList<>();
        for (String key : ownedKeys(c)) {
            if (RedisKeyUtil.globMatch(pattern, key)) {
                matches.add(RespValue.bulk(key));
            }
        }
        return RespValue.array(matches);
    }

    private static RespValue scan(Cmd c) {
        if (c.size() < 2) {
            return c.wrongArity();
        }
        Long cursorValue = c.longArg(1);
        if (cursorValue == null || cursorValue < 0) {
            return c.error("ERR invalid cursor");
        }
        String match = null;
        int count = 10;
        String typeFilter = null;
        for (int i = 2; i < c.size(); i++) {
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
                case "TYPE" -> {
                    if (i + 1 >= c.size()) {
                        return c.syntaxError();
                    }
                    typeFilter = c.arg(++i).toLowerCase(Locale.ROOT);
                }
                default -> {
                    return c.syntaxError();
                }
            }
        }
        List<String> keys = ownedKeys(c);
        int start = (int) Math.min(cursorValue, keys.size());
        int scanned = 0;
        List<RespValue> matches = new ArrayList<>();
        while (start + scanned < keys.size() && scanned < count) {
            String key = keys.get(start + scanned);
            scanned++;
            if (match != null && !RedisKeyUtil.globMatch(match, key)) {
                continue;
            }
            if (typeFilter != null) {
                RedisStore.Entry entry = c.engine.store.get(c.db(), key);
                if (entry == null || !entry.type.equals(typeFilter)) {
                    continue;
                }
            }
            matches.add(RespValue.bulk(key));
        }
        long next = start + scanned >= keys.size() ? 0 : start + scanned;
        return RespValue.array(RespValue.bulk(String.valueOf(next)), RespValue.array(matches));
    }

    private static RespValue randomKey(Cmd c) {
        List<String> keys = ownedKeys(c);
        if (keys.isEmpty()) {
            return RespValue.nullBulk();
        }
        return RespValue.bulk(keys.get(ThreadLocalRandom.current().nextInt(keys.size())));
    }

    private static RespValue rename(Cmd c, boolean nx) {
        if (c.size() != 3) {
            return c.wrongArity();
        }
        String src = c.arg(1);
        String dst = c.arg(2);
        RedisStore.Entry source = c.engine.store.get(c.db(), src);
        if (source == null) {
            return c.error("ERR no such key");
        }
        if (src.equals(dst)) {
            return nx ? RespValue.integer(0) : c.ok();
        }
        boolean dstExists = c.engine.store.get(c.db(), dst) != null;
        if (nx && dstExists) {
            return RespValue.integer(0);
        }
        if (dstExists) {
            c.engine.store.remove(c.db(), dst);
        }
        RedisStore.Db db = c.engine.store.db(c.db());
        db.entries.remove(src);
        c.engine.store.markModified(c.db(), src);
        db.entries.put(dst, source);
        c.engine.store.markModified(c.db(), dst);
        return nx ? RespValue.integer(1) : c.ok();
    }

    private static List<String> ownedKeys(Cmd c) {
        List<String> keys = c.engine.store.keys(c.db());
        if (c.engine.mode != RedisMode.CLUSTER) {
            return keys;
        }
        List<String> owned = new ArrayList<>();
        for (String key : keys) {
            if (c.node.ownedByCluster(RedisKeyUtil.slot(key))) {
                owned.add(key);
            }
        }
        return owned;
    }
}