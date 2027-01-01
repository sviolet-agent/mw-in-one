package io.mwone.plugins.redis;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Sorted-set commands, including score/lex ranges, ZADD options, set algebra and blocking
 * BZPOPMIN/BZPOPMAX.
 */
final class ZSetCommands {

    private ZSetCommands() {
    }

    static RespValue handle(Cmd c) {
        switch (c.cmd()) {
            case "ZADD":
                return zadd(c);
            case "ZREM":
                return zrem(c);
            case "ZSCORE":
                return zscore(c);
            case "ZMSCORE":
                return zmscore(c);
            case "ZCARD":
                return zcard(c);
            case "ZCOUNT":
                return zcount(c);
            case "ZLEXCOUNT":
                return zlexcount(c);
            case "ZRANK":
            case "ZREVRANK":
                return zrank(c);
            case "ZRANGE":
                return zrange(c);
            case "ZREVRANGE":
                return zrevrange(c);
            case "ZRANGEBYSCORE":
            case "ZREVRANGEBYSCORE":
                return zrangebyscore(c);
            case "ZRANGEBYLEX":
            case "ZREVRANGEBYLEX":
                return zrangebylex(c);
            case "ZREMRANGEBYRANK":
                return zremrangebyrank(c);
            case "ZREMRANGEBYSCORE":
                return zremrangebyscore(c);
            case "ZREMRANGEBYLEX":
                return zremrangebylex(c);
            case "ZINCRBY":
                return zincrby(c);
            case "ZPOPMIN":
            case "ZPOPMAX":
                return zpop(c);
            case "BZPOPMIN":
            case "BZPOPMAX":
                return bzpop(c);
            case "ZUNION":
            case "ZINTER":
            case "ZDIFF":
                return zsetOp(c, false);
            case "ZUNIONSTORE":
            case "ZINTERSTORE":
            case "ZDIFFSTORE":
                return zsetOp(c, true);
            case "ZSCAN":
                return zscan(c);
            case "ZRANDMEMBER":
                return zrandmember(c);
            default:
                return null;
        }
    }

    // ------------------------------------------------------------------ helpers

    private static boolean wrongType(Cmd c, String key) {
        RedisStore.Entry entry = c.engine.store.get(c.db(), key);
        return entry != null && !RedisStore.ZSET.equals(entry.type);
    }

    private static Map<String, Double> zset(Cmd c, String key) {
        RedisStore.Entry entry = c.engine.store.get(c.db(), key);
        return entry == null || entry.zset == null ? new LinkedHashMap<>() : entry.zset;
    }

    private static RespValue withScores(Cmd c, List<Map.Entry<String, Double>> entries) {
        List<RespValue> out = new ArrayList<>();
        if (c.conn.protocol >= 3) {
            for (var e : entries) {
                out.add(RespValue.array(RespValue.bulk(e.getKey()), RespValue.doubleValue(e.getValue())));
            }
        } else {
            for (var e : entries) {
                out.add(RespValue.bulk(e.getKey()));
                out.add(RespValue.doubleValue(e.getValue()));
            }
        }
        return RespValue.array(out);
    }

    private static RespValue members(List<Map.Entry<String, Double>> entries) {
        List<RespValue> out = new ArrayList<>(entries.size());
        for (var e : entries) {
            out.add(RespValue.bulk(e.getKey()));
        }
        return RespValue.array(out);
    }

    private static final class ScoreBound {
        final double value;
        final boolean exclusive;

        ScoreBound(double value, boolean exclusive) {
            this.value = value;
            this.exclusive = exclusive;
        }

        boolean accepts(double score) {
            return exclusive ? (value > 0 ? score < value : score > value) : (value > 0 ? score <= value : score >= value);
        }

        boolean acceptsMin(double score) {
            if (Double.isInfinite(value)) {
                return value > 0 ? false : true;
            }
            return exclusive ? score > value : score >= value;
        }

        boolean acceptsMax(double score) {
            if (Double.isInfinite(value)) {
                return value < 0 ? false : true;
            }
            return exclusive ? score < value : score <= value;
        }
    }

    private static ScoreBound parseScoreBound(String raw) {
        String value = raw.toLowerCase(Locale.ROOT);
        boolean exclusive = value.startsWith("(");
        if (exclusive) {
            value = value.substring(1);
        }
        if ("-inf".equals(value)) {
            return new ScoreBound(Double.NEGATIVE_INFINITY, exclusive);
        }
        if ("+inf".equals(value) || "inf".equals(value)) {
            return new ScoreBound(Double.POSITIVE_INFINITY, exclusive);
        }
        Double parsed = RedisKeyUtil.toDouble(value);
        if (parsed == null) {
            return null;
        }
        return new ScoreBound(parsed, exclusive);
    }

    private static final class LexBound {
        final String value;
        final boolean inclusive;
        final int infinity; // -1 for -, +1 for +

        LexBound(String value, boolean inclusive, int infinity) {
            this.value = value;
            this.inclusive = inclusive;
            this.infinity = infinity;
        }
    }

    private static LexBound parseLexBound(String raw) {
        if ("-".equals(raw)) {
            return new LexBound(null, true, -1);
        }
        if ("+".equals(raw)) {
            return new LexBound(null, true, 1);
        }
        if (raw.startsWith("[")) {
            return new LexBound(raw.substring(1), true, 0);
        }
        if (raw.startsWith("(")) {
            return new LexBound(raw.substring(1), false, 0);
        }
        return null;
    }

    private static boolean lexInRange(String member, LexBound min, LexBound max) {
        if (min.infinity < 0) {
            // no lower bound
        } else if (min.infinity > 0) {
            return false;
        } else {
            int cmp = member.compareTo(min.value);
            if (min.inclusive ? cmp < 0 : cmp <= 0) {
                return false;
            }
        }
        if (max.infinity > 0) {
            return true;
        }
        if (max.infinity < 0) {
            return false;
        }
        int cmp = member.compareTo(max.value);
        return max.inclusive ? cmp <= 0 : cmp < 0;
    }

    private static int normalizeRank(long index, int size) {
        if (index < 0) {
            long v = size + index;
            return v < 0 ? -1 : (int) v;
        }
        return index > Integer.MAX_VALUE ? Integer.MAX_VALUE : (int) index;
    }

    // ------------------------------------------------------------------ basic operations

    private static RespValue zadd(Cmd c) {
        if (c.size() < 4) {
            return c.wrongArity();
        }
        String key = c.arg(1);
        boolean nx = false;
        boolean xx = false;
        boolean gt = false;
        boolean lt = false;
        boolean ch = false;
        boolean incr = false;
        int i = 2;
        while (i < c.size()) {
            String option = c.arg(i).toUpperCase(Locale.ROOT);
            switch (option) {
                case "NX" -> nx = true;
                case "XX" -> xx = true;
                case "GT" -> gt = true;
                case "LT" -> lt = true;
                case "CH" -> ch = true;
                case "INCR" -> incr = true;
                default -> {
                    break;
                }
            }
            if ("NX".equals(option) || "XX".equals(option) || "GT".equals(option) || "LT".equals(option)
                    || "CH".equals(option) || "INCR".equals(option)) {
                i++;
            } else {
                break;
            }
        }
        if (nx && xx) {
            return c.error("ERR XX and NX options at the same time are not compatible");
        }
        if ((gt && lt) || (nx && (gt || lt))) {
            return c.error("ERR GT, LT, and/or NX options at the same time are not compatible");
        }
        if (incr && (c.size() - i) != 2) {
            return c.error("ERR INCR option supports a single increment-element pair");
        }
        int pairs = c.size() - i;
        if (pairs <= 0 || pairs % 2 != 0) {
            return c.error("ERR syntax error");
        }
        if (wrongType(c, key)) {
            return c.wrongType();
        }
        List<Double> scores = new ArrayList<>(pairs / 2);
        List<String> members = new ArrayList<>(pairs / 2);
        for (int j = i; j < c.size(); j += 2) {
            Double score = RedisKeyUtil.toDouble(c.arg(j));
            if (score == null) {
                return c.error("ERR value is not a valid float");
            }
            scores.add(score);
            members.add(c.arg(j + 1));
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), key);
        if (entry == null) {
            entry = c.engine.store.getOrCreate(c.db(), key, RedisStore.ZSET);
            entry.zset = new LinkedHashMap<>();
        }
        if (entry.zset == null) {
            entry.zset = new LinkedHashMap<>();
        }
        long added = 0;
        long changed = 0;
        boolean anyChange = false;
        RespValue incrReply = RespValue.nullBulk();
        for (int j = 0; j < scores.size(); j++) {
            String member = members.get(j);
            double newScore = scores.get(j);
            Double oldScore = entry.zset.get(member);
            if (nx && oldScore != null) {
                continue;
            }
            if (xx && oldScore == null) {
                continue;
            }
            if (incr && oldScore != null) {
                newScore = oldScore + newScore;
                if (Double.isNaN(newScore)) {
                    return c.error("ERR resulting score is not a number (NaN)");
                }
            }
            if (gt && oldScore != null && newScore <= oldScore) {
                continue;
            }
            if (lt && oldScore != null && newScore >= oldScore) {
                continue;
            }
            if (oldScore == null) {
                added++;
            } else if (oldScore != newScore) {
                changed++;
            }
            entry.zset.put(member, newScore);
            anyChange = true;
            if (incr) {
                incrReply = RespValue.doubleValue(newScore);
            }
        }
        if (anyChange) {
            c.engine.store.markModified(c.db(), key);
            if (added > 0) {
                c.engine.signalKey(c.db(), key);
            }
        }
        if (incr) {
            return incrReply;
        }
        return RespValue.integer(ch ? added + changed : added);
    }

    private static RespValue zrem(Cmd c) {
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
            if (entry.zset.remove(c.arg(i)) != null) {
                removed++;
            }
        }
        if (removed > 0) {
            c.engine.store.markModified(c.db(), key);
            c.engine.store.removeEntryIfEmpty(c.db(), key, entry);
        }
        return RespValue.integer(removed);
    }

    private static RespValue zscore(Cmd c) {
        if (c.size() != 3) {
            return c.wrongArity();
        }
        if (wrongType(c, c.arg(1))) {
            return c.wrongType();
        }
        Double score = zset(c, c.arg(1)).get(c.arg(2));
        return score == null ? RespValue.nullBulk() : RespValue.doubleValue(score);
    }

    private static RespValue zmscore(Cmd c) {
        if (c.size() < 3) {
            return c.wrongArity();
        }
        if (wrongType(c, c.arg(1))) {
            return c.wrongType();
        }
        Map<String, Double> map = zset(c, c.arg(1));
        List<RespValue> result = new ArrayList<>();
        for (int i = 2; i < c.size(); i++) {
            Double score = map.get(c.arg(i));
            result.add(score == null ? RespValue.nullBulk() : RespValue.doubleValue(score));
        }
        return RespValue.array(result);
    }

    private static RespValue zcard(Cmd c) {
        if (c.size() != 2) {
            return c.wrongArity();
        }
        if (wrongType(c, c.arg(1))) {
            return c.wrongType();
        }
        return RespValue.integer(zset(c, c.arg(1)).size());
    }

    private static RespValue zcount(Cmd c) {
        if (c.size() != 4) {
            return c.wrongArity();
        }
        ScoreBound min = parseScoreBound(c.arg(2));
        ScoreBound max = parseScoreBound(c.arg(3));
        if (min == null || max == null) {
            return c.error("ERR min or max is not a float");
        }
        if (wrongType(c, c.arg(1))) {
            return c.wrongType();
        }
        long count = 0;
        for (double score : zset(c, c.arg(1)).values()) {
            if (min.acceptsMin(score) && max.acceptsMax(score)) {
                count++;
            }
        }
        return RespValue.integer(count);
    }

    private static RespValue zlexcount(Cmd c) {
        if (c.size() != 4) {
            return c.wrongArity();
        }
        LexBound min = parseLexBound(c.arg(2));
        LexBound max = parseLexBound(c.arg(3));
        if (min == null || max == null) {
            return c.error("ERR min or max not valid string range item");
        }
        if (wrongType(c, c.arg(1))) {
            return c.wrongType();
        }
        long count = 0;
        for (String member : zset(c, c.arg(1)).keySet()) {
            if (lexInRange(member, min, max)) {
                count++;
            }
        }
        return RespValue.integer(count);
    }

    private static RespValue zrank(Cmd c) {
        boolean rev = "ZREVRANK".equals(c.cmd());
        boolean withScore = c.size() == 4 && "WITHSCORE".equalsIgnoreCase(c.arg(3));
        if (c.size() != 3 && c.size() != 4) {
            return c.wrongArity();
        }
        if (c.size() == 4 && !withScore) {
            return c.syntaxError();
        }
        if (wrongType(c, c.arg(1))) {
            return c.wrongType();
        }
        List<Map.Entry<String, Double>> entries = RedisEngine.sortedZset(zset(c, c.arg(1)));
        int index = -1;
        for (int i = 0; i < entries.size(); i++) {
            if (entries.get(i).getKey().equals(c.arg(2))) {
                index = i;
                break;
            }
        }
        if (index < 0) {
            return withScore ? RespValue.nullArray() : RespValue.nullBulk();
        }
        long rank = rev ? entries.size() - 1 - index : index;
        double score = entries.get(index).getValue();
        if (withScore) {
            return RespValue.array(RespValue.integer(rank), RespValue.doubleValue(score));
        }
        return RespValue.integer(rank);
    }

    // ------------------------------------------------------------------ ranges

    private static RespValue zrange(Cmd c) {
        if (c.size() < 4) {
            return c.wrongArity();
        }
        String key = c.arg(1);
        String startRaw = c.arg(2);
        String stopRaw = c.arg(3);
        boolean byScore = false;
        boolean byLex = false;
        boolean rev = false;
        boolean withScores = false;
        int limitOffset = 0;
        int limitCount = -1;
        boolean limitSet = false;
        for (int i = 4; i < c.size(); i++) {
            String option = c.arg(i).toUpperCase(Locale.ROOT);
            switch (option) {
                case "BYSCORE" -> byScore = true;
                case "BYLEX" -> byLex = true;
                case "REV" -> rev = true;
                case "WITHSCORES" -> withScores = true;
                case "LIMIT" -> {
                    if (i + 2 >= c.size() || limitSet) {
                        return c.syntaxError();
                    }
                    Integer offset = c.intArg(++i);
                    Integer count = c.intArg(++i);
                    if (offset == null || count == null) {
                        return c.notInteger();
                    }
                    limitOffset = offset;
                    limitCount = count;
                    limitSet = true;
                }
                default -> {
                    return c.syntaxError();
                }
            }
        }
        if (byScore && byLex) {
            return c.syntaxError();
        }
        if (byLex && withScores) {
            return c.syntaxError();
        }
        if (limitSet && !byScore && !byLex) {
            return c.error("ERR syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX");
        }
        if (wrongType(c, key)) {
            return c.wrongType();
        }
        Map<String, Double> map = zset(c, key);
        if (map.isEmpty()) {
            return RespValue.array();
        }
        List<Map.Entry<String, Double>> sorted = RedisEngine.sortedZset(map);
        List<Map.Entry<String, Double>> selected;
        if (byScore) {
            ScoreBound min = parseScoreBound(rev ? stopRaw : startRaw);
            ScoreBound max = parseScoreBound(rev ? startRaw : stopRaw);
            if (min == null || max == null) {
                return c.error("ERR min or max is not a float");
            }
            selected = new ArrayList<>();
            for (var e : sorted) {
                if (min.acceptsMin(e.getValue()) && max.acceptsMax(e.getValue())) {
                    selected.add(e);
                }
            }
            if (rev) {
                java.util.Collections.reverse(selected);
            }
            selected = applyLimit(selected, limitOffset, limitCount);
        } else if (byLex) {
            LexBound min = parseLexBound(rev ? stopRaw : startRaw);
            LexBound max = parseLexBound(rev ? startRaw : stopRaw);
            if (min == null || max == null) {
                return c.error("ERR min or max not valid string range item");
            }
            selected = new ArrayList<>();
            for (var e : sorted) {
                if (lexInRange(e.getKey(), min, max)) {
                    selected.add(e);
                }
            }
            if (rev) {
                java.util.Collections.reverse(selected);
            }
            selected = applyLimit(selected, limitOffset, limitCount);
        } else {
            Long startValue = c.longArg(2);
            Long stopValue = c.longArg(3);
            if (startValue == null || stopValue == null) {
                return c.notInteger();
            }
            List<Map.Entry<String, Double>> ordered = new ArrayList<>(sorted);
            if (rev) {
                java.util.Collections.reverse(ordered);
            }
            int size = ordered.size();
            int start = normalizeRank(startValue, size);
            int stop = normalizeRank(stopValue, size);
            if (start < 0) {
                start = 0;
            }
            if (stop >= size) {
                stop = size - 1;
            }
            selected = new ArrayList<>();
            if (start <= stop && start < size) {
                for (int i = start; i <= stop; i++) {
                    selected.add(ordered.get(i));
                }
            }
        }
        return withScores ? withScores(c, selected) : members(selected);
    }

    private static List<Map.Entry<String, Double>> applyLimit(List<Map.Entry<String, Double>> entries, int offset, int count) {
        if (offset < 0) {
            offset = 0;
        }
        if (offset >= entries.size()) {
            return List.of();
        }
        int end = count < 0 ? entries.size() : Math.min(entries.size(), offset + count);
        if (end <= offset) {
            return List.of();
        }
        return new ArrayList<>(entries.subList(offset, end));
    }

    private static RespValue zrevrange(Cmd c) {
        if (c.size() != 4 && c.size() != 5) {
            return c.wrongArity();
        }
        boolean withScores = c.size() == 5 && "WITHSCORES".equalsIgnoreCase(c.arg(4));
        if (c.size() == 5 && !withScores) {
            return c.syntaxError();
        }
        Long startValue = c.longArg(2);
        Long stopValue = c.longArg(3);
        if (startValue == null || stopValue == null) {
            return c.notInteger();
        }
        String key = c.arg(1);
        if (wrongType(c, key)) {
            return c.wrongType();
        }
        List<Map.Entry<String, Double>> entries = RedisEngine.sortedZset(zset(c, key));
        java.util.Collections.reverse(entries);
        int size = entries.size();
        int start = normalizeRank(startValue, size);
        int stop = normalizeRank(stopValue, size);
        if (start < 0) {
            start = 0;
        }
        if (stop >= size) {
            stop = size - 1;
        }
        List<Map.Entry<String, Double>> selected = new ArrayList<>();
        if (start <= stop && start < size) {
            for (int i = start; i <= stop; i++) {
                selected.add(entries.get(i));
            }
        }
        return withScores ? withScores(c, selected) : members(selected);
    }

    private static RespValue zrangebyscore(Cmd c) {
        boolean rev = "ZREVRANGEBYSCORE".equals(c.cmd());
        if (c.size() < 4) {
            return c.wrongArity();
        }
        String key = c.arg(1);
        ScoreBound min = parseScoreBound(rev ? c.arg(3) : c.arg(2));
        ScoreBound max = parseScoreBound(rev ? c.arg(2) : c.arg(3));
        if (min == null || max == null) {
            return c.error("ERR min or max is not a float");
        }
        boolean withScores = false;
        int offset = 0;
        int count = -1;
        for (int i = 4; i < c.size(); i++) {
            String option = c.arg(i).toUpperCase(Locale.ROOT);
            if ("WITHSCORES".equals(option)) {
                withScores = true;
            } else if ("LIMIT".equals(option)) {
                if (i + 2 >= c.size()) {
                    return c.syntaxError();
                }
                Integer o = c.intArg(++i);
                Integer n = c.intArg(++i);
                if (o == null || n == null) {
                    return c.notInteger();
                }
                offset = o;
                count = n;
            } else {
                return c.syntaxError();
            }
        }
        if (wrongType(c, key)) {
            return c.wrongType();
        }
        List<Map.Entry<String, Double>> sorted = RedisEngine.sortedZset(zset(c, key));
        if (rev) {
            java.util.Collections.reverse(sorted);
        }
        List<Map.Entry<String, Double>> selected = new ArrayList<>();
        for (var e : sorted) {
            if (min.acceptsMin(e.getValue()) && max.acceptsMax(e.getValue())) {
                selected.add(e);
            }
        }
        selected = applyLimit(selected, offset, count);
        return withScores ? withScores(c, selected) : members(selected);
    }

    private static RespValue zrangebylex(Cmd c) {
        boolean rev = "ZREVRANGEBYLEX".equals(c.cmd());
        if (c.size() < 4) {
            return c.wrongArity();
        }
        String key = c.arg(1);
        LexBound min = parseLexBound(rev ? c.arg(3) : c.arg(2));
        LexBound max = parseLexBound(rev ? c.arg(2) : c.arg(3));
        if (min == null || max == null) {
            return c.error("ERR min or max not valid string range item");
        }
        int offset = 0;
        int count = -1;
        for (int i = 4; i < c.size(); i++) {
            if (!"LIMIT".equalsIgnoreCase(c.arg(i)) || i + 2 >= c.size()) {
                return c.syntaxError();
            }
            Integer o = c.intArg(++i);
            Integer n = c.intArg(++i);
            if (o == null || n == null) {
                return c.notInteger();
            }
            offset = o;
            count = n;
        }
        if (wrongType(c, key)) {
            return c.wrongType();
        }
        List<Map.Entry<String, Double>> sorted = RedisEngine.sortedZset(zset(c, key));
        if (rev) {
            java.util.Collections.reverse(sorted);
        }
        List<Map.Entry<String, Double>> selected = new ArrayList<>();
        for (var e : sorted) {
            if (lexInRange(e.getKey(), min, max)) {
                selected.add(e);
            }
        }
        return members(applyLimit(selected, offset, count));
    }

    private static RespValue zremrangebyrank(Cmd c) {
        if (c.size() != 4) {
            return c.wrongArity();
        }
        Long startValue = c.longArg(2);
        Long stopValue = c.longArg(3);
        if (startValue == null || stopValue == null) {
            return c.notInteger();
        }
        String key = c.arg(1);
        if (wrongType(c, key)) {
            return c.wrongType();
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), key);
        if (entry == null) {
            return RespValue.integer(0);
        }
        List<Map.Entry<String, Double>> sorted = RedisEngine.sortedZset(entry.zset);
        int size = sorted.size();
        int start = normalizeRank(startValue, size);
        int stop = normalizeRank(stopValue, size);
        if (start < 0) {
            start = 0;
        }
        if (stop >= size) {
            stop = size - 1;
        }
        long removed = 0;
        if (start <= stop && start < size) {
            for (int i = start; i <= stop; i++) {
                entry.zset.remove(sorted.get(i).getKey());
                removed++;
            }
        }
        if (removed > 0) {
            c.engine.store.markModified(c.db(), key);
            c.engine.store.removeEntryIfEmpty(c.db(), key, entry);
        }
        return RespValue.integer(removed);
    }

    private static RespValue zremrangebyscore(Cmd c) {
        if (c.size() != 4) {
            return c.wrongArity();
        }
        ScoreBound min = parseScoreBound(c.arg(2));
        ScoreBound max = parseScoreBound(c.arg(3));
        if (min == null || max == null) {
            return c.error("ERR min or max is not a float");
        }
        String key = c.arg(1);
        if (wrongType(c, key)) {
            return c.wrongType();
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), key);
        if (entry == null) {
            return RespValue.integer(0);
        }
        List<String> toRemove = new ArrayList<>();
        for (var e : entry.zset.entrySet()) {
            if (min.acceptsMin(e.getValue()) && max.acceptsMax(e.getValue())) {
                toRemove.add(e.getKey());
            }
        }
        for (String member : toRemove) {
            entry.zset.remove(member);
        }
        if (!toRemove.isEmpty()) {
            c.engine.store.markModified(c.db(), key);
            c.engine.store.removeEntryIfEmpty(c.db(), key, entry);
        }
        return RespValue.integer(toRemove.size());
    }

    private static RespValue zremrangebylex(Cmd c) {
        if (c.size() != 4) {
            return c.wrongArity();
        }
        LexBound min = parseLexBound(c.arg(2));
        LexBound max = parseLexBound(c.arg(3));
        if (min == null || max == null) {
            return c.error("ERR min or max not valid string range item");
        }
        String key = c.arg(1);
        if (wrongType(c, key)) {
            return c.wrongType();
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), key);
        if (entry == null) {
            return RespValue.integer(0);
        }
        List<String> toRemove = new ArrayList<>();
        for (String member : entry.zset.keySet()) {
            if (lexInRange(member, min, max)) {
                toRemove.add(member);
            }
        }
        for (String member : toRemove) {
            entry.zset.remove(member);
        }
        if (!toRemove.isEmpty()) {
            c.engine.store.markModified(c.db(), key);
            c.engine.store.removeEntryIfEmpty(c.db(), key, entry);
        }
        return RespValue.integer(toRemove.size());
    }

    private static RespValue zincrby(Cmd c) {
        if (c.size() != 4) {
            return c.wrongArity();
        }
        Double increment = RedisKeyUtil.toDouble(c.arg(2));
        if (increment == null) {
            return c.error("ERR value is not a valid float");
        }
        String key = c.arg(1);
        if (wrongType(c, key)) {
            return c.wrongType();
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), key);
        if (entry == null) {
            entry = c.engine.store.getOrCreate(c.db(), key, RedisStore.ZSET);
            entry.zset = new LinkedHashMap<>();
        }
        if (entry.zset == null) {
            entry.zset = new LinkedHashMap<>();
        }
        Double old = entry.zset.get(c.arg(3));
        double next = (old == null ? 0 : old) + increment;
        if (Double.isNaN(next) || Double.isInfinite(next)) {
            return c.error("ERR resulting score is not a number (NaN)");
        }
        boolean added = old == null;
        entry.zset.put(c.arg(3), next);
        c.engine.store.markModified(c.db(), key);
        if (added) {
            c.engine.signalKey(c.db(), key);
        }
        return RespValue.doubleValue(next);
    }

    private static RespValue zpop(Cmd c) {
        boolean max = "ZPOPMAX".equals(c.cmd());
        if (c.size() != 2 && c.size() != 3) {
            return c.wrongArity();
        }
        Integer count = null;
        if (c.size() == 3) {
            count = c.intArg(2);
            if (count == null) {
                return c.notInteger();
            }
            if (count < 0) {
                return c.error("ERR value is out of range, must be positive");
            }
        }
        String key = c.arg(1);
        if (wrongType(c, key)) {
            return c.wrongType();
        }
        RedisStore.Entry entry = c.engine.store.get(c.db(), key);
        if (entry == null || entry.zset.isEmpty()) {
            return RESP_EMPTY_ARRAY();
        }
        if (count != null && count == 0) {
            return RESP_EMPTY_ARRAY();
        }
        List<Map.Entry<String, Double>> sorted = RedisEngine.sortedZset(entry.zset);
        if (max) {
            java.util.Collections.reverse(sorted);
        }
        int take = count == null ? 1 : Math.min(count, sorted.size());
        List<Map.Entry<String, Double>> popped = new ArrayList<>(sorted.subList(0, take));
        for (var e : popped) {
            entry.zset.remove(e.getKey());
        }
        c.engine.store.markModified(c.db(), key);
        c.engine.store.removeEntryIfEmpty(c.db(), key, entry);
        if (count == null) {
            Map.Entry<String, Double> only = popped.get(0);
            return RespValue.array(RespValue.bulk(only.getKey()), RespValue.doubleValue(only.getValue()));
        }
        return withScores(c, popped);
    }

    private static RespValue RESP_EMPTY_ARRAY() {
        return RespValue.array();
    }

    private static RespValue bzpop(Cmd c) {
        if (c.size() < 3) {
            return c.wrongArity();
        }
        boolean max = "BZPOPMAX".equals(c.cmd());
        List<String> keys = new ArrayList<>();
        for (int i = 1; i < c.size() - 1; i++) {
            keys.add(c.arg(i));
        }
        Double seconds = RedisKeyUtil.toDouble(c.arg(c.size() - 1));
        if (seconds == null || seconds < 0) {
            return seconds == null ? c.error("ERR timeout is not a float or out of range") : c.error("ERR timeout is negative");
        }
        long timeoutMs = seconds == 0 ? 0 : Math.max(1L, Math.round(seconds * 1000.0));
        BlockingManager.BlockOp op = new BlockingManager.BlockOp(c.conn, c.db(), keys,
                max ? BlockingManager.Type.ZMAX : BlockingManager.Type.ZMIN, null, false, false, timeoutMs);
        RespValue immediate = c.engine.blocking.tryImmediate(op);
        if (immediate != null) {
            return immediate;
        }
        c.engine.blocking.register(op);
        return RespValue.noReply();
    }

    // ------------------------------------------------------------------ set algebra

    private static RespValue zsetOp(Cmd c, boolean store) {
        boolean union = c.cmd().startsWith("ZUNION");
        boolean inter = c.cmd().startsWith("ZINTER");
        boolean diff = c.cmd().startsWith("ZDIFF");
        int index = store ? 2 : 1;
        if (c.size() <= index) {
            return c.wrongArity();
        }
        Integer numKeys = c.intArg(index);
        if (numKeys == null) {
            return c.notInteger();
        }
        if (numKeys < 1 || index + 1 + numKeys > c.size()) {
            return c.error("ERR at least 1 input key is needed for '" + c.cmd().toLowerCase(Locale.ROOT) + "' command");
        }
        int keysStart = index + 1;
        List<String> keys = new ArrayList<>();
        for (int i = 0; i < numKeys; i++) {
            keys.add(c.arg(keysStart + i));
        }
        for (String key : keys) {
            if (wrongType(c, key)) {
                return c.wrongType();
            }
        }
        double[] weights = new double[numKeys];
        java.util.Arrays.fill(weights, 1.0);
        String aggregate = "SUM";
        boolean withScores = false;
        int optionIndex = keysStart + numKeys;
        while (optionIndex < c.size()) {
            String option = c.arg(optionIndex).toUpperCase(Locale.ROOT);
            switch (option) {
                case "WEIGHTS" -> {
                    if (diff || optionIndex + numKeys >= c.size()) {
                        return c.syntaxError();
                    }
                    for (int i = 0; i < numKeys; i++) {
                        Double weight = RedisKeyUtil.toDouble(c.arg(++optionIndex));
                        if (weight == null) {
                            return c.error("ERR weight value is not a float");
                        }
                        weights[i] = weight;
                    }
                    optionIndex++;
                }
                case "AGGREGATE" -> {
                    if (diff || optionIndex + 1 >= c.size()) {
                        return c.syntaxError();
                    }
                    aggregate = c.arg(++optionIndex).toUpperCase(Locale.ROOT);
                    if (!"SUM".equals(aggregate) && !"MIN".equals(aggregate) && !"MAX".equals(aggregate)) {
                        return c.syntaxError();
                    }
                    optionIndex++;
                }
                case "WITHSCORES" -> {
                    if (store) {
                        return c.syntaxError();
                    }
                    withScores = true;
                    optionIndex++;
                }
                default -> {
                    return c.syntaxError();
                }
            }
        }
        List<Map<String, Double>> sets = new ArrayList<>();
        for (String key : keys) {
            sets.add(new LinkedHashMap<>(zset(c, key)));
        }
        LinkedHashMap<String, Double> result = new LinkedHashMap<>();
        if (union) {
            Map<String, Double> acc = new LinkedHashMap<>();
            for (int i = 0; i < sets.size(); i++) {
                for (var e : sets.get(i).entrySet()) {
                    double weighted = e.getValue() * weights[i];
                    Double old = acc.get(e.getKey());
                    if (old == null) {
                        acc.put(e.getKey(), weighted);
                    } else {
                        acc.put(e.getKey(), aggregate(old, weighted, aggregate));
                    }
                }
            }
            result.putAll(acc);
        } else if (inter) {
            Map<String, Double> first = sets.get(0);
            for (var e : first.entrySet()) {
                String member = e.getKey();
                boolean present = true;
                double acc = e.getValue() * weights[0];
                for (int i = 1; i < sets.size(); i++) {
                    Double other = sets.get(i).get(member);
                    if (other == null) {
                        present = false;
                        break;
                    }
                    acc = aggregate(acc, other * weights[i], aggregate);
                }
                if (present) {
                    result.put(member, acc);
                }
            }
        } else if (diff) {
            Map<String, Double> first = sets.get(0);
            for (var e : first.entrySet()) {
                boolean found = false;
                for (int i = 1; i < sets.size(); i++) {
                    if (sets.get(i).containsKey(e.getKey())) {
                        found = true;
                        break;
                    }
                }
                if (!found) {
                    result.put(e.getKey(), e.getValue());
                }
            }
        }
        if (store) {
            String dest = c.arg(1);
            if (result.isEmpty()) {
                c.engine.store.remove(c.db(), dest);
                return RespValue.integer(0);
            }
            c.engine.store.remove(c.db(), dest);
            RedisStore.Entry destEntry = c.engine.store.getOrCreate(c.db(), dest, RedisStore.ZSET);
            destEntry.zset = result;
            c.engine.store.markModified(c.db(), dest);
            c.engine.signalKey(c.db(), dest);
            return RespValue.integer(result.size());
        }
        List<Map.Entry<String, Double>> sorted = RedisEngine.sortedZset(result);
        return withScores ? withScores(c, sorted) : members(sorted);
    }

    private static double aggregate(double a, double b, String mode) {
        return switch (mode) {
            case "MIN" -> Math.min(a, b);
            case "MAX" -> Math.max(a, b);
            default -> a + b;
        };
    }

    private static RespValue zscan(Cmd c) {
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
        List<String> members = entry == null ? List.of() : new ArrayList<>(entry.zset.keySet());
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
            result.add(RespValue.bulk(RedisKeyUtil.formatDouble(entry.zset.get(member))));
        }
        long next = start + scanned >= members.size() ? 0 : start + scanned;
        return RespValue.array(RespValue.bulk(String.valueOf(next)), RespValue.array(result));
    }

    private static RespValue zrandmember(Cmd c) {
        if (c.size() < 2 || c.size() > 4) {
            return c.wrongArity();
        }
        boolean withScores = c.size() == 4 && "WITHSCORES".equalsIgnoreCase(c.arg(3));
        if (c.size() == 4 && !withScores) {
            return c.syntaxError();
        }
        String key = c.arg(1);
        if (wrongType(c, key)) {
            return c.wrongType();
        }
        Map<String, Double> map = zset(c, key);
        List<String> all = new ArrayList<>(map.keySet());
        if (c.size() == 2) {
            if (all.isEmpty()) {
                return RespValue.nullBulk();
            }
            return RespValue.bulk(all.get(ThreadLocalRandom.current().nextInt(all.size())));
        }
        Integer count = c.intArg(2);
        if (count == null) {
            return c.notInteger();
        }
        if (count == 0 || all.isEmpty()) {
            return RespValue.array();
        }
        List<String> picked = new ArrayList<>();
        ThreadLocalRandom random = ThreadLocalRandom.current();
        if (count > 0) {
            List<String> copy = new ArrayList<>(all);
            int take = Math.min(count, copy.size());
            for (int i = 0; i < take; i++) {
                picked.add(copy.remove(random.nextInt(copy.size())));
            }
        } else {
            for (int i = 0; i < -count; i++) {
                picked.add(all.get(random.nextInt(all.size())));
            }
        }
        List<Map.Entry<String, Double>> entries = new ArrayList<>();
        for (String member : picked) {
            entries.add(new java.util.AbstractMap.SimpleEntry<>(member, map.get(member)));
        }
        return withScores ? withScores(c, entries) : members(entries);
    }
}
