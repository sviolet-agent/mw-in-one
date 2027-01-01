package io.mwone.plugins.redis;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Locale;

/**
 * String commands, including SET options, numeric counters, ranges and bit operations.
 */
final class StringCommands {

    private static final long MAX_STRING = 512L * 1024 * 1024;

    private StringCommands() {
    }

    static RespValue handle(Cmd c) {
        switch (c.cmd()) {
            case "GET":
                return get(c);
            case "SET":
                return set(c);
            case "SETNX":
                return setnx(c);
            case "SETEX":
                return setex(c, false);
            case "PSETEX":
                return setex(c, true);
            case "MSET":
                return mset(c);
            case "MSETNX":
                return msetnx(c);
            case "MGET":
                return mget(c);
            case "GETSET":
                return getset(c);
            case "GETDEL":
                return getdel(c);
            case "GETEX":
                return getex(c);
            case "APPEND":
                return append(c);
            case "STRLEN":
                return strlen(c);
            case "INCR":
                return incrBy(c, 1L);
            case "DECR":
                return incrBy(c, -1L);
            case "INCRBY":
                return incrBy(c, null);
            case "DECRBY":
                return incrBy(c, null);
            case "INCRBYFLOAT":
                return incrByFloat(c);
            case "GETRANGE":
            case "SUBSTR":
                return getrange(c);
            case "SETRANGE":
                return setrange(c);
            case "SETBIT":
                return setbit(c);
            case "GETBIT":
                return getbit(c);
            case "BITCOUNT":
                return bitcount(c);
            default:
                return null;
        }
    }

    private static RespValue get(Cmd c) {
        if (c.size() != 2) {
            return c.wrongArity();
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), c.arg(1));
        if (entry == null) {
            return RespValue.nullBulk();
        }
        if (!RedisStore.STRING.equals(entry.type)) {
            return c.wrongType();
        }
        return RespValue.bulkOrNull(entry.string);
    }

    private static RespValue set(Cmd c) {
        if (c.size() < 3) {
            return c.wrongArity();
        }
        String key = c.arg(1);
        byte[] value = c.bytesAt(2);
        boolean nx = false;
        boolean xx = false;
        boolean get = false;
        boolean keepTtl = false;
        long expireAt = 0;
        boolean expireSet = false;
        for (int i = 3; i < c.size(); i++) {
            String option = c.arg(i).toUpperCase(Locale.ROOT);
            switch (option) {
                case "NX" -> {
                    if (nx || xx) {
                        return c.syntaxError();
                    }
                    nx = true;
                }
                case "XX" -> {
                    if (nx || xx) {
                        return c.syntaxError();
                    }
                    xx = true;
                }
                case "GET" -> get = true;
                case "KEEPTTL" -> {
                    if (expireSet) {
                        return c.syntaxError();
                    }
                    keepTtl = true;
                }
                case "EX", "PX", "EXAT", "PXAT" -> {
                    if (expireSet || keepTtl || i + 1 >= c.size()) {
                        return c.syntaxError();
                    }
                    Long amount = c.longArg(++i);
                    if (amount == null || amount <= 0) {
                        return c.error("ERR invalid expire time in 'set' command");
                    }
                    try {
                        long now = System.currentTimeMillis();
                        if ("EX".equals(option)) {
                            expireAt = Math.addExact(now, Math.multiplyExact(amount, 1000L));
                        } else if ("PX".equals(option)) {
                            expireAt = Math.addExact(now, amount);
                        } else if ("EXAT".equals(option)) {
                            expireAt = Math.multiplyExact(amount, 1000L);
                        } else {
                            expireAt = amount;
                        }
                    } catch (ArithmeticException e) {
                        return c.error("ERR invalid expire time in 'set' command");
                    }
                    expireSet = true;
                }
                default -> {
                    return c.syntaxError();
                }
            }
        }
        RedisStore.Entry existing = c.engine.store.get(c.db(), key);
        if (get && existing != null && !RedisStore.STRING.equals(existing.type)) {
            return c.wrongType();
        }
        RespValue oldReply = get ? (existing == null ? RespValue.nullBulk() : RespValue.bulkOrNull(existing.string)) : null;
        if (nx && existing != null) {
            return get ? oldReply : RespValue.nullBulk();
        }
        if (xx && existing == null) {
            return get ? oldReply : RespValue.nullBulk();
        }
        RedisStore.Entry entry = new RedisStore.Entry(RedisStore.STRING);
        entry.string = value;
        if (keepTtl && existing != null && existing.expireAt > 0) {
            entry.expireAt = existing.expireAt;
        } else if (expireSet) {
            entry.expireAt = expireAt;
        }
        c.engine.store.put(c.db(), key, entry);
        return get ? oldReply : c.ok();
    }

    private static RespValue setnx(Cmd c) {
        if (c.size() != 3) {
            return c.wrongArity();
        }
        String key = c.arg(1);
        if (c.engine.store.get(c.db(), key) != null) {
            return RespValue.integer(0);
        }
        writeString(c, key, c.bytesAt(2), 0);
        return RespValue.integer(1);
    }

    private static RespValue setex(Cmd c, boolean millis) {
        if (c.size() != 4) {
            return c.wrongArity();
        }
        Long amount = c.longArg(2);
        if (amount == null || amount <= 0) {
            return c.error("ERR invalid expire time in 'setex' command");
        }
        long expireAt;
        try {
            expireAt = Math.addExact(System.currentTimeMillis(), millis ? amount : Math.multiplyExact(amount, 1000L));
        } catch (ArithmeticException e) {
            return c.error("ERR invalid expire time in 'setex' command");
        }
        writeString(c, c.arg(1), c.bytesAt(3), expireAt);
        return c.ok();
    }

    private static void writeString(Cmd c, String key, byte[] value, long expireAt) {
        RedisStore.Entry entry = new RedisStore.Entry(RedisStore.STRING);
        entry.string = value;
        entry.expireAt = expireAt;
        c.engine.store.put(c.db(), key, entry);
    }

    private static RespValue mset(Cmd c) {
        if (c.size() < 3 || c.size() % 2 != 1) {
            return c.wrongArity();
        }
        for (int i = 1; i < c.size(); i += 2) {
            writeString(c, c.arg(i), c.bytesAt(i + 1), 0);
        }
        return c.ok();
    }

    private static RespValue msetnx(Cmd c) {
        if (c.size() < 3 || c.size() % 2 != 1) {
            return c.wrongArity();
        }
        for (int i = 1; i < c.size(); i += 2) {
            if (c.engine.store.get(c.db(), c.arg(i)) != null) {
                return RespValue.integer(0);
            }
        }
        for (int i = 1; i < c.size(); i += 2) {
            writeString(c, c.arg(i), c.bytesAt(i + 1), 0);
        }
        return RespValue.integer(1);
    }

    private static RespValue mget(Cmd c) {
        if (c.size() < 2) {
            return c.wrongArity();
        }
        RespValue[] values = new RespValue[c.size() - 1];
        for (int i = 1; i < c.size(); i++) {
            RedisStore.Entry entry = c.engine.store.get(c.db(), c.arg(i));
            values[i - 1] = entry != null && RedisStore.STRING.equals(entry.type) && entry.string != null
                    ? RespValue.bulk(entry.string) : RespValue.nullBulk();
        }
        return RespValue.array(values);
    }

    private static RespValue getset(Cmd c) {
        if (c.size() != 3) {
            return c.wrongArity();
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), c.arg(1));
        if (entry != null && !RedisStore.STRING.equals(entry.type)) {
            return c.wrongType();
        }
        RespValue old = entry == null ? RespValue.nullBulk() : RespValue.bulkOrNull(entry.string);
        writeString(c, c.arg(1), c.bytesAt(2), 0);
        return old;
    }

    private static RespValue getdel(Cmd c) {
        if (c.size() != 2) {
            return c.wrongArity();
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), c.arg(1));
        if (entry == null) {
            return RespValue.nullBulk();
        }
        if (!RedisStore.STRING.equals(entry.type)) {
            return c.wrongType();
        }
        c.engine.store.remove(c.db(), c.arg(1));
        return RespValue.bulkOrNull(entry.string);
    }

    private static RespValue getex(Cmd c) {
        if (c.size() < 2) {
            return c.wrongArity();
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), c.arg(1));
        if (entry != null && !RedisStore.STRING.equals(entry.type)) {
            return c.wrongType();
        }
        if (c.size() > 2) {
            if (c.size() != 3 && c.size() != 4) {
                return c.syntaxError();
            }
            String option = c.arg(2).toUpperCase(Locale.ROOT);
            if ("PERSIST".equals(option)) {
                if (c.size() != 3) {
                    return c.syntaxError();
                }
                if (entry != null) {
                    c.engine.store.persist(c.db(), c.arg(1), entry);
                }
            } else {
                if (c.size() != 4) {
                    return c.syntaxError();
                }
                Long amount = c.longArg(3);
                if (amount == null || amount <= 0) {
                    return c.error("ERR invalid expire time in 'getex' command");
                }
                long now = System.currentTimeMillis();
                long expireAt;
                try {
                    expireAt = switch (option) {
                        case "EX" -> Math.addExact(now, Math.multiplyExact(amount, 1000L));
                        case "PX" -> Math.addExact(now, amount);
                        case "EXAT" -> Math.multiplyExact(amount, 1000L);
                        case "PXAT" -> amount;
                        default -> throw new IllegalArgumentException();
                    };
                } catch (ArithmeticException | IllegalArgumentException e) {
                    return c.syntaxError();
                }
                if (entry != null) {
                    if (expireAt <= now) {
                        c.engine.store.remove(c.db(), c.arg(1));
                        return RespValue.nullBulk();
                    }
                    c.engine.store.setExpire(c.db(), c.arg(1), entry, expireAt);
                }
            }
        }
        return entry == null ? RespValue.nullBulk() : RespValue.bulkOrNull(entry.string);
    }

    private static RespValue append(Cmd c) {
        if (c.size() != 3) {
            return c.wrongArity();
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), c.arg(1));
        if (entry != null && !RedisStore.STRING.equals(entry.type)) {
            return c.wrongType();
        }
        byte[] suffix = c.bytesAt(2);
        byte[] current = entry == null || entry.string == null ? new byte[0] : entry.string;
        if ((long) current.length + suffix.length > MAX_STRING) {
            return c.error("ERR string exceeds maximum allowed size");
        }
        byte[] result = new byte[current.length + suffix.length];
        System.arraycopy(current, 0, result, 0, current.length);
        System.arraycopy(suffix, 0, result, current.length, suffix.length);
        if (entry == null) {
            writeString(c, c.arg(1), result, 0);
        } else {
            entry.string = result;
            c.engine.store.markModified(c.db(), c.arg(1));
        }
        return RespValue.integer(result.length);
    }

    private static RespValue strlen(Cmd c) {
        if (c.size() != 2) {
            return c.wrongArity();
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), c.arg(1));
        if (entry == null) {
            return RespValue.integer(0);
        }
        if (!RedisStore.STRING.equals(entry.type)) {
            return c.wrongType();
        }
        return RespValue.integer(entry.string == null ? 0 : entry.string.length);
    }

    private static RespValue incrBy(Cmd c, Long fixed) {
        if (c.size() != (fixed == null ? 3 : 2)) {
            return c.wrongArity();
        }
        long delta;
        if (fixed != null) {
            delta = fixed;
        } else {
            Long parsed = c.longArg(2);
            if (parsed == null) {
                return c.notInteger();
            }
            delta = "DECRBY".equals(c.cmd()) ? -parsed : parsed;
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), c.arg(1));
        if (entry != null && !RedisStore.STRING.equals(entry.type)) {
            return c.wrongType();
        }
        long current = 0;
        if (entry != null && entry.string != null && entry.string.length > 0) {
            Long parsed = RedisKeyUtil.toLong(RedisKeyUtil.str(entry.string));
            if (parsed == null) {
                return c.notInteger();
            }
            current = parsed;
        }
        long next;
        try {
            next = Math.addExact(current, delta);
        } catch (ArithmeticException e) {
            return c.error("ERR increment or decrement would overflow");
        }
        byte[] value = Long.toString(next).getBytes(StandardCharsets.US_ASCII);
        if (entry == null) {
            writeString(c, c.arg(1), value, 0);
        } else {
            entry.string = value;
            c.engine.store.markModified(c.db(), c.arg(1));
        }
        return RespValue.integer(next);
    }

    private static RespValue incrByFloat(Cmd c) {
        if (c.size() != 3) {
            return c.wrongArity();
        }
        Double increment = RedisKeyUtil.toDouble(c.arg(2));
        if (increment == null) {
            return c.notFloat();
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), c.arg(1));
        if (entry != null && !RedisStore.STRING.equals(entry.type)) {
            return c.wrongType();
        }
        double current = 0;
        if (entry != null && entry.string != null && entry.string.length > 0) {
            try {
                current = Double.parseDouble(RedisKeyUtil.str(entry.string));
            } catch (NumberFormatException e) {
                return c.notFloat();
            }
        }
        double result = current + increment;
        if (Double.isNaN(result) || Double.isInfinite(result)) {
            return c.error("ERR increment would produce NaN or Infinity");
        }
        String formatted = RedisKeyUtil.formatDouble(result);
        byte[] value = formatted.getBytes(StandardCharsets.ISO_8859_1);
        if (entry == null) {
            writeString(c, c.arg(1), value, 0);
        } else {
            entry.string = value;
            c.engine.store.markModified(c.db(), c.arg(1));
        }
        return RespValue.bulk(formatted);
    }

    private static RespValue getrange(Cmd c) {
        if (c.size() != 4) {
            return c.wrongArity();
        }
        Integer start = c.intArg(2);
        Integer end = c.intArg(3);
        if (start == null || end == null) {
            return c.notInteger();
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), c.arg(1));
        if (entry == null) {
            return RespValue.bulk("");
        }
        if (!RedisStore.STRING.equals(entry.type)) {
            return c.wrongType();
        }
        byte[] value = entry.string == null ? new byte[0] : entry.string;
        int len = value.length;
        int s = start < 0 ? len + start : start;
        int e = end < 0 ? len + end : end;
        if (s < 0) {
            s = 0;
        }
        if (e < 0 || s >= len || s > e) {
            return RespValue.bulk("");
        }
        if (e >= len) {
            e = len - 1;
        }
        return RespValue.bulk(Arrays.copyOfRange(value, s, e + 1));
    }

    private static RespValue setrange(Cmd c) {
        if (c.size() != 4) {
            return c.wrongArity();
        }
        Integer offset = c.intArg(2);
        if (offset == null || offset < 0) {
            return c.error("ERR offset is out of range");
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), c.arg(1));
        if (entry != null && !RedisStore.STRING.equals(entry.type)) {
            return c.wrongType();
        }
        byte[] value = c.bytesAt(3);
        if (value.length == 0) {
            return RespValue.integer(entry == null || entry.string == null ? 0 : entry.string.length);
        }
        if ((long) offset + value.length > MAX_STRING) {
            return c.error("ERR string exceeds maximum allowed size");
        }
        byte[] current = entry == null || entry.string == null ? new byte[0] : entry.string;
        int newLength = Math.max(current.length, offset + value.length);
        byte[] result = Arrays.copyOf(current, newLength);
        System.arraycopy(value, 0, result, offset, value.length);
        if (entry == null) {
            writeString(c, c.arg(1), result, 0);
        } else {
            entry.string = result;
            c.engine.store.markModified(c.db(), c.arg(1));
        }
        return RespValue.integer(newLength);
    }

    private static RespValue setbit(Cmd c) {
        if (c.size() != 4) {
            return c.wrongArity();
        }
        Long offset = c.longArg(2);
        if (offset == null || offset < 0 || offset > MAX_STRING * 8) {
            return c.error("ERR bit offset is not an integer or out of range");
        }
        Long bitValue = c.longArg(3);
        if (bitValue == null || (bitValue != 0 && bitValue != 1)) {
            return c.error("ERR bit is not an integer or out of range");
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), c.arg(1));
        if (entry != null && !RedisStore.STRING.equals(entry.type)) {
            return c.wrongType();
        }
        byte[] current = entry == null || entry.string == null ? new byte[0] : entry.string;
        int byteIndex = (int) (offset / 8);
        byte[] result = current.length > byteIndex ? current : Arrays.copyOf(current, byteIndex + 1);
        int mask = 0x80 >> (offset % 8);
        boolean old = (result[byteIndex] & mask) != 0;
        if (bitValue == 1) {
            result[byteIndex] = (byte) (result[byteIndex] | mask);
        } else {
            result[byteIndex] = (byte) (result[byteIndex] & ~mask);
        }
        if (entry == null) {
            writeString(c, c.arg(1), result, 0);
        } else {
            entry.string = result;
            c.engine.store.markModified(c.db(), c.arg(1));
        }
        return RespValue.integer(old ? 1 : 0);
    }

    private static RespValue getbit(Cmd c) {
        if (c.size() != 3) {
            return c.wrongArity();
        }
        Long offset = c.longArg(2);
        if (offset == null || offset < 0) {
            return c.error("ERR bit offset is not an integer or out of range");
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), c.arg(1));
        if (entry == null) {
            return RespValue.integer(0);
        }
        if (!RedisStore.STRING.equals(entry.type)) {
            return c.wrongType();
        }
        byte[] value = entry.string == null ? new byte[0] : entry.string;
        int byteIndex = (int) (offset / 8);
        if (byteIndex >= value.length) {
            return RespValue.integer(0);
        }
        int mask = 0x80 >> (offset % 8);
        return RespValue.integer((value[byteIndex] & mask) != 0 ? 1 : 0);
    }

    private static RespValue bitcount(Cmd c) {
        if (c.size() != 2 && c.size() != 4 && c.size() != 5) {
            return c.wrongArity();
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), c.arg(1));
        if (entry == null) {
            return RespValue.integer(0);
        }
        if (!RedisStore.STRING.equals(entry.type)) {
            return c.wrongType();
        }
        byte[] value = entry.string == null ? new byte[0] : entry.string;
        boolean bitUnits = false;
        Integer start = null;
        Integer end = null;
        if (c.size() >= 4) {
            start = c.intArg(2);
            end = c.intArg(3);
            if (start == null || end == null) {
                return c.notInteger();
            }
            if (c.size() == 5) {
                String unit = c.arg(4).toUpperCase(Locale.ROOT);
                if ("BIT".equals(unit)) {
                    bitUnits = true;
                } else if (!"BYTE".equals(unit)) {
                    return c.syntaxError();
                }
            }
        }
        if (start == null) {
            long count = 0;
            for (byte b : value) {
                count += Integer.bitCount(b & 0xFF);
            }
            return RespValue.integer(count);
        }
        if (!bitUnits) {
            int len = value.length;
            int s = start < 0 ? len + start : start;
            int e = end < 0 ? len + end : end;
            if (s < 0) {
                s = 0;
            }
            if (e < 0 || s >= len || s > e) {
                return RespValue.integer(0);
            }
            if (e >= len) {
                e = len - 1;
            }
            long count = 0;
            for (int i = s; i <= e; i++) {
                count += Integer.bitCount(value[i] & 0xFF);
            }
            return RespValue.integer(count);
        }
        long totalBits = (long) value.length * 8;
        long s = start < 0 ? totalBits + start : start;
        long e = end < 0 ? totalBits + end : end;
        if (s < 0) {
            s = 0;
        }
        if (e < 0 || s >= totalBits || s > e) {
            return RespValue.integer(0);
        }
        if (e >= totalBits) {
            e = totalBits - 1;
        }
        long count = 0;
        for (long bit = s; bit <= e; bit++) {
            int byteIndex = (int) (bit / 8);
            int mask = 0x80 >> (bit % 8);
            if ((value[byteIndex] & mask) != 0) {
                count++;
            }
        }
        return RespValue.integer(count);
    }
}
