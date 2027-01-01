package io.mwone.plugins.redis;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Supported Redis command names and cluster key positions. Every command listed in
 * {@link #KNOWN} is handled by exactly one command group.
 */
final class CommandRegistry {

    static final Set<String> KNOWN = Set.of(
            // server / connection
            "PING", "ECHO", "QUIT", "HELLO", "AUTH", "SELECT", "CLIENT", "RESET", "COMMAND", "INFO",
            "CONFIG", "ROLE", "TIME", "LASTSAVE", "DBSIZE", "FLUSHDB", "FLUSHALL", "READONLY",
            "READWRITE", "ACL", "MODULE", "MEMORY", "SHUTDOWN", "SAVE", "BGSAVE", "BGREWRITEAOF",
            "DEBUG", "WAIT", "SLOWLOG", "LATENCY", "FUNCTION", "MONITOR",
            // keys
            "DEL", "UNLINK", "EXISTS", "EXPIRE", "PEXPIRE", "EXPIREAT", "PEXPIREAT", "TTL", "PTTL",
            "PERSIST", "EXPIRETIME", "PEXPIRETIME", "TYPE", "KEYS", "SCAN", "RANDOMKEY", "RENAME",
            "RENAMENX", "TOUCH",
            // strings
            "GET", "SET", "SETNX", "SETEX", "PSETEX", "MSET", "MSETNX", "MGET", "GETSET", "GETDEL",
            "GETEX", "APPEND", "STRLEN", "INCR", "DECR", "INCRBY", "DECRBY", "INCRBYFLOAT",
            "GETRANGE", "SUBSTR", "SETRANGE", "SETBIT", "GETBIT", "BITCOUNT",
            // hashes
            "HSET", "HSETNX", "HMSET", "HGET", "HMGET", "HGETALL", "HDEL", "HEXISTS", "HLEN",
            "HKEYS", "HVALS", "HINCRBY", "HINCRBYFLOAT", "HSCAN", "HRANDFIELD",
            // lists
            "LPUSH", "RPUSH", "LPUSHX", "RPUSHX", "LPOP", "RPOP", "LLEN", "LRANGE", "LINDEX",
            "LSET", "LREM", "LTRIM", "LINSERT", "LMOVE", "RPOPLPUSH", "BLPOP", "BRPOP", "BLMOVE",
            "BRPOPLPUSH",
            // sets
            "SADD", "SREM", "SMEMBERS", "SISMEMBER", "SMISMEMBER", "SCARD", "SPOP", "SRANDMEMBER",
            "SMOVE", "SINTER", "SUNION", "SDIFF", "SINTERSTORE", "SUNIONSTORE", "SDIFFSTORE", "SSCAN",
            // sorted sets
            "ZADD", "ZREM", "ZSCORE", "ZMSCORE", "ZCARD", "ZCOUNT", "ZLEXCOUNT", "ZRANK",
            "ZREVRANK", "ZRANGE", "ZREVRANGE", "ZRANGEBYSCORE", "ZREVRANGEBYSCORE", "ZRANGEBYLEX",
            "ZREVRANGEBYLEX", "ZREMRANGEBYRANK", "ZREMRANGEBYSCORE", "ZREMRANGEBYLEX", "ZINCRBY",
            "ZPOPMIN", "ZPOPMAX", "BZPOPMIN", "BZPOPMAX", "ZUNION", "ZINTER", "ZDIFF", "ZUNIONSTORE",
            "ZINTERSTORE", "ZDIFFSTORE", "ZSCAN", "ZRANDMEMBER",
            // pub/sub
            "SUBSCRIBE", "UNSUBSCRIBE", "PSUBSCRIBE", "PUNSUBSCRIBE", "PUBLISH", "PUBSUB",
            // scripting
            "EVAL", "EVALSHA", "EVAL_RO", "EVALSHA_RO", "SCRIPT",
            // transactions
            "MULTI", "EXEC", "DISCARD", "WATCH", "UNWATCH",
            // modes
            "CLUSTER", "SENTINEL");

    static final Set<String> DISALLOWED_IN_MULTI = Set.of(
            "MULTI", "EXEC", "DISCARD", "WATCH", "UNWATCH", "SUBSCRIBE", "UNSUBSCRIBE", "PSUBSCRIBE",
            "PUNSUBSCRIBE", "BLPOP", "BRPOP", "BZPOPMIN", "BZPOPMAX", "BLMOVE", "BRPOPLPUSH");

    static final Set<String> DISALLOWED_IN_LUA = Set.of(
            "SUBSCRIBE", "UNSUBSCRIBE", "PSUBSCRIBE", "PUNSUBSCRIBE", "BLPOP", "BRPOP", "BZPOPMIN",
            "BZPOPMAX", "BLMOVE", "BRPOPLPUSH", "MULTI", "EXEC", "DISCARD", "WATCH", "UNWATCH",
            "EVAL", "EVALSHA", "EVAL_RO", "EVALSHA_RO", "SCRIPT", "QUIT", "HELLO", "AUTH", "CLUSTER",
            "SENTINEL", "SHUTDOWN", "SAVE", "BGSAVE", "BGREWRITEAOF", "MONITOR", "DEBUG", "CLIENT");

    private static final Set<String> SINGLE_FIRST_KEY = Set.of(
            "GET", "SET", "SETNX", "SETEX", "PSETEX", "GETSET", "GETDEL", "GETEX", "APPEND", "STRLEN",
            "INCR", "DECR", "INCRBY", "DECRBY", "INCRBYFLOAT", "GETRANGE", "SUBSTR", "SETRANGE",
            "SETBIT", "GETBIT", "BITCOUNT", "TYPE", "TTL", "PTTL", "PERSIST", "EXPIRE", "PEXPIRE",
            "EXPIREAT", "PEXPIREAT", "EXPIRETIME", "PEXPIRETIME", "HGET", "HSET", "HSETNX", "HMSET",
            "HMGET", "HGETALL", "HDEL", "HEXISTS", "HLEN", "HKEYS", "HVALS", "HINCRBY",
            "HINCRBYFLOAT", "HSCAN", "HRANDFIELD", "LPUSH", "RPUSH", "LPUSHX", "RPUSHX", "LPOP",
            "RPOP", "LLEN", "LRANGE", "LINDEX", "LSET", "LREM", "LTRIM", "LINSERT", "SADD", "SREM",
            "SMEMBERS", "SISMEMBER", "SMISMEMBER", "SCARD", "SPOP", "SRANDMEMBER", "SSCAN", "ZADD",
            "ZREM", "ZSCORE", "ZMSCORE", "ZCARD", "ZCOUNT", "ZLEXCOUNT", "ZRANK", "ZREVRANK",
            "ZRANGE", "ZREVRANGE", "ZRANGEBYSCORE", "ZREVRANGEBYSCORE", "ZRANGEBYLEX",
            "ZREVRANGEBYLEX", "ZREMRANGEBYRANK", "ZREMRANGEBYSCORE", "ZREMRANGEBYLEX", "ZINCRBY",
            "ZPOPMIN", "ZPOPMAX", "ZSCAN", "ZRANDMEMBER");

    private CommandRegistry() {
    }

    static boolean known(String cmd) {
        return KNOWN.contains(cmd);
    }

    /**
     * Keys used for cluster slot routing/MOVED/CROSSSLOT checks. Empty means no key routing.
     * Malformed argument lists return an empty list and are rejected later by the command.
     */
    static List<String> keysFor(String cmd, List<String> args) {
        int size = args.size();
        switch (cmd) {
            case "DEL", "UNLINK", "EXISTS", "MGET", "TOUCH", "WATCH", "SINTER", "SUNION", "SDIFF":
                return size > 1 ? args.subList(1, size) : List.of();
            case "MSET", "MSETNX": {
                List<String> keys = new ArrayList<>();
                for (int i = 1; i < size; i += 2) {
                    keys.add(args.get(i));
                }
                return keys;
            }
            case "RENAME", "RENAMENX", "SMOVE", "LMOVE", "RPOPLPUSH", "BRPOPLPUSH", "BLMOVE":
                return size >= 3 ? List.of(args.get(1), args.get(2)) : List.of();
            case "BLPOP", "BRPOP", "BZPOPMIN", "BZPOPMAX":
                return size >= 3 ? args.subList(1, size - 1) : List.of();
            case "EVAL", "EVALSHA", "EVAL_RO", "EVALSHA_RO": {
                Integer numKeys = size > 2 ? intOrNull(args.get(2)) : null;
                if (numKeys == null || numKeys < 0 || 3 + numKeys > size) {
                    return List.of();
                }
                return args.subList(3, 3 + numKeys);
            }
            case "ZUNION", "ZINTER", "ZDIFF": {
                Integer numKeys = size > 1 ? intOrNull(args.get(1)) : null;
                if (numKeys == null || numKeys < 0 || 2 + numKeys > size) {
                    return List.of();
                }
                return args.subList(2, 2 + numKeys);
            }
            case "ZUNIONSTORE", "ZINTERSTORE", "ZDIFFSTORE": {
                if (size < 2) {
                    return List.of();
                }
                Integer numKeys = size > 2 ? intOrNull(args.get(2)) : null;
                if (numKeys == null || numKeys < 0 || 3 + numKeys > size) {
                    return List.of(args.get(1));
                }
                List<String> keys = new ArrayList<>();
                keys.add(args.get(1));
                keys.addAll(args.subList(3, 3 + numKeys));
                return keys;
            }
            case "SINTERSTORE", "SUNIONSTORE", "SDIFFSTORE":
                return size > 1 ? args.subList(1, size) : List.of();
            default:
                if (SINGLE_FIRST_KEY.contains(cmd)) {
                    return size > 1 ? List.of(args.get(1)) : List.of();
                }
                return List.of();
        }
    }

    private static Integer intOrNull(String value) {
        Long parsed = RedisKeyUtil.toLong(value);
        if (parsed == null || parsed > Integer.MAX_VALUE || parsed < Integer.MIN_VALUE) {
            return null;
        }
        return parsed.intValue();
    }
}
