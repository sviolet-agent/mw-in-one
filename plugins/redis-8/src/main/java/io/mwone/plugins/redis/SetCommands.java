package io.mwone.plugins.redis;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Set commands.
 */
final class SetCommands {

    private SetCommands() {
    }

    static RespValue handle(Cmd c) {
        switch (c.cmd()) {
            case "SADD":
                return sadd(c);
            case "SREM":
                return srem(c);
            case "SMEMBERS":
                return smembers(c);
            case "SISMEMBER":
                return sismember(c);
            case "SMISMEMBER":
                return smismember(c);
            case "SCARD":
                return scard(c);
            case "SPOP":
                return spop(c);
            case "SRANDMEMBER":
                return srandmember(c);
            case "SMOVE":
                return smove(c);
            case "SINTER":
            case "SUNION":
            case "SDIFF":
                return setOp(c, false);
            case "SINTERSTORE":
            case "SUNIONSTORE":
            case "SDIFFSTORE":
                return setOp(c, true);
            case "SSCAN":
                return sscan(c);
            default:
                return null;
        }
    }

    private static RedisStore.Entry getSet(Cmd c, String key) {
        RedisStore.Entry entry = c.engine.store.get(c.db(), key);
        if (entry != null && !RedisStore.SET.equals(entry.type)) {
            return null;
        }
        return entry;
    }

    private static boolean wrongType(Cmd c, String key) {
        RedisStore.Entry entry = c.engine.store.get(c.db(), key);
        return entry != null && !RedisStore.SET.equals(entry.type);
    }

    private static RespValue setReply(Cmd c, List<String> members) {
        List<RespValue> values = new ArrayList<>(members.size());
        for (String member : members) {
            values.add(RespValue.bulk(member));
        }
        if (c.conn.protocol >= 3) {
            return RespValue.set(values);
        }
        return RespValue.array(values);
    }

    private static RespValue sadd(Cmd c) {
        if (c.size() < 3) {
            return c.wrongArity();
        }
        String key = c.arg(1);
        if (wrongType(c, key)) {
            return c.wrongType();
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), key);
        if (entry == null) {
            entry = c.engine.store.getOrCreate(c.db(), key, RedisStore.SET);
            entry.set = new LinkedHashSet<>();
        }
        if (entry.set == null) {
            entry.set = new LinkedHashSet<>();
        }
        long added = 0;
        for (int i = 2; i < c.size(); i++) {
            if (entry.set.add(c.arg(i))) {
                added++;
            }
        }
        if (added > 0) {
            c.engine.store.markModified(c.db(), key);
        }
        return RespValue.integer(added);
    }

    private static RespValue srem(Cmd c) {
        if (c.size() < 3) {
            return c.wrongArity();
        }
        String key = c.arg(1);
        if (wrongType(c, key)) {
            return c.wrongType();
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), key);
        if (entry == null) {
            return RespValue.integer(0);
        }
        long removed = 0;
        for (int i = 2; i < c.size(); i++) {
            if (entry.set.remove(c.arg(i))) {
                removed++;
            }
        }
        if (removed > 0) {
            c.engine.store.markModified(c.db(), key);
            c.engine.store.removeEntryIfEmpty(c.db(), key, entry);
        }
        return RespValue.integer(removed);
    }

    private static RespValue smembers(Cmd c) {
        if (c.size() != 2) {
            return c.wrongArity();
        }
        if (wrongType(c, c.arg(1))) {
            return c.wrongType();
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), c.arg(1));
        return setReply(c, entry == null ? List.of() : new ArrayList<>(entry.set));
    }

    private static RespValue sismember(Cmd c) {
        if (c.size() != 3) {
            return c.wrongArity();
        }
        if (wrongType(c, c.arg(1))) {
            return c.wrongType();
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), c.arg(1));
        return RespValue.integer(entry != null && entry.set.contains(c.arg(2)) ? 1 : 0);
    }

    private static RespValue smismember(Cmd c) {
        if (c.size() < 3) {
            return c.wrongArity();
        }
        if (wrongType(c, c.arg(1))) {
            return c.wrongType();
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), c.arg(1));
        List<RespValue> result = new ArrayList<>();
        for (int i = 2; i < c.size(); i++) {
            result.add(RespValue.integer(entry != null && entry.set.contains(c.arg(i)) ? 1 : 0));
        }
        return RespValue.array(result);
    }

    private static RespValue scard(Cmd c) {
        if (c.size() != 2) {
            return c.wrongArity();
        }
        if (wrongType(c, c.arg(1))) {
            return c.wrongType();
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), c.arg(1));
        return RespValue.integer(entry == null ? 0 : entry.set.size());
    }

    private static RespValue spop(Cmd c) {
        if (c.size() != 2 && c.size() != 3) {
            return c.wrongArity();
        }
        String key = c.arg(1);
        if (wrongType(c, key)) {
            return c.wrongType();
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), key);
        if (c.size() == 2) {
            if (entry == null || entry.set.isEmpty()) {
                return RespValue.nullBulk();
            }
            List<String> members = new ArrayList<>(entry.set);
            String picked = members.get(ThreadLocalRandom.current().nextInt(members.size()));
            entry.set.remove(picked);
            c.engine.store.markModified(c.db(), key);
            c.engine.store.removeEntryIfEmpty(c.db(), key, entry);
            return RespValue.bulk(picked);
        }
        Integer count = c.intArg(2);
        if (count == null) {
            return c.notInteger();
        }
        if (count < 0) {
            return c.error("ERR value is out of range, must be positive");
        }
        if (entry == null || entry.set.isEmpty() || count == 0) {
            return setReply(c, List.of());
        }
        List<String> members = new ArrayList<>(entry.set);
        ThreadLocalRandom random = ThreadLocalRandom.current();
        List<String> picked = new ArrayList<>();
        int take = Math.min(count, members.size());
        for (int i = 0; i < take; i++) {
            picked.add(members.remove(random.nextInt(members.size())));
        }
        entry.set.removeAll(picked);
        c.engine.store.markModified(c.db(), key);
        c.engine.store.removeEntryIfEmpty(c.db(), key, entry);
        return setReply(c, picked);
    }

    private static RespValue srandmember(Cmd c) {
        if (c.size() != 2 && c.size() != 3) {
            return c.wrongArity();
        }
        String key = c.arg(1);
        if (wrongType(c, key)) {
            return c.wrongType();
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), key);
        if (entry == null || entry.set.isEmpty()) {
            return c.size() == 2 ? RespValue.nullBulk() : RespValue.array();
        }
        List<String> members = new ArrayList<>(entry.set);
        ThreadLocalRandom random = ThreadLocalRandom.current();
        if (c.size() == 2) {
            return RespValue.bulk(members.get(random.nextInt(members.size())));
        }
        Integer count = c.intArg(2);
        if (count == null) {
            return c.notInteger();
        }
        if (count == 0) {
            return RespValue.array();
        }
        List<RespValue> result = new ArrayList<>();
        if (count > 0) {
            List<String> copy = new ArrayList<>(members);
            int take = Math.min(count, copy.size());
            for (int i = 0; i < take; i++) {
                result.add(RespValue.bulk(copy.remove(random.nextInt(copy.size()))));
            }
        } else {
            for (int i = 0; i < -count; i++) {
                result.add(RespValue.bulk(members.get(random.nextInt(members.size()))));
            }
        }
        return RespValue.array(result);
    }

    private static RespValue smove(Cmd c) {
        if (c.size() != 4) {
            return c.wrongArity();
        }
        String srcKey = c.arg(1);
        String dstKey = c.arg(2);
        String member = c.arg(3);
        if (wrongType(c, srcKey) || wrongType(c, dstKey)) {
            return c.wrongType();
        }
        RedisStore.Entry src = c.engine.store.get(c.db(), srcKey);
        if (src == null || !src.set.contains(member)) {
            return RespValue.integer(0);
        }
        if (srcKey.equals(dstKey)) {
            return RespValue.integer(1);
        }
        src.set.remove(member);
        c.engine.store.markModified(c.db(), srcKey);
        c.engine.store.removeEntryIfEmpty(c.db(), srcKey, src);
        RedisStore.Entry dst = c.engine.store.get(c.db(), dstKey);
        if (dst == null) {
            dst = c.engine.store.getOrCreate(c.db(), dstKey, RedisStore.SET);
            dst.set = new LinkedHashSet<>();
        }
        if (dst.set == null) {
            dst.set = new LinkedHashSet<>();
        }
        dst.set.add(member);
        c.engine.store.markModified(c.db(), dstKey);
        return RespValue.integer(1);
    }

    private static RespValue setOp(Cmd c, boolean store) {
        String cmd = c.cmd();
        int firstKey = store ? 2 : 1;
        if (c.size() <= firstKey) {
            return c.wrongArity();
        }
        List<String> keys = new ArrayList<>();
        for (int i = firstKey; i < c.size(); i++) {
            keys.add(c.arg(i));
        }
        for (String key : keys) {
            if (wrongType(c, key)) {
                return c.wrongType();
            }
        }
        LinkedHashSet<String> result = new LinkedHashSet<>();
        String operation = store ? cmd.substring(0, cmd.length() - 5) : cmd;
        for (int i = 0; i < keys.size(); i++) {
            RedisStore.Entry entry = c.engine.store.get(c.db(), keys.get(i));
            Set<String> members = entry == null || entry.set == null ? Set.of() : entry.set;
            if (i == 0) {
                result.addAll(members);
                if ("SINTER".equals(operation) || "SINTERSTORE".equals(cmd)) {
                    // intersection handled below
                }
            } else {
                switch (operation) {
                    case "SINTER" -> result.retainAll(members);
                    case "SUNION" -> result.addAll(members);
                    case "SDIFF" -> result.removeAll(members);
                    default -> {
                    }
                }
            }
            if ("SINTER".equals(operation) && result.isEmpty()) {
                break;
            }
        }
        if (!store) {
            return setReply(c, new ArrayList<>(result));
        }
        String dest = c.arg(1);
        if (result.isEmpty()) {
            c.engine.store.remove(c.db(), dest);
            return RespValue.integer(0);
        }
        c.engine.store.remove(c.db(), dest);
        RedisStore.Entry destEntry = c.engine.store.getOrCreate(c.db(), dest, RedisStore.SET);
        destEntry.set = result;
        c.engine.store.markModified(c.db(), dest);
        return RespValue.integer(result.size());
    }

    private static RespValue sscan(Cmd c) {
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
        if (wrongType(c, c.arg(1))) {
            return c.wrongType();
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), c.arg(1));
        List<String> members = entry == null ? List.of() : new ArrayList<>(entry.set);
        int start = (int) Math.min(cursorValue, members.size());
        int scanned = 0;
        List<RespValue> result = new ArrayList<>();
        while (start + scanned < members.size() && scanned < count) {
            String member = members.get(start + scanned);
            scanned++;
            if (match != null && !RedisKeyUtil.globMatch(match, member)) {
                continue;
            }
            result.add(RespValue.bulk(member));
        }
        long next = start + scanned >= members.size() ? 0 : start + scanned;
        return RespValue.array(RespValue.bulk(String.valueOf(next)), RespValue.array(result));
    }
}