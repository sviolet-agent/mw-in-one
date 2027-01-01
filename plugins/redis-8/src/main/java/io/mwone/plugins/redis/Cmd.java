package io.mwone.plugins.redis;

import java.util.List;
import java.util.Locale;

/**
 * Parsed command context passed to the command-group handlers.
 */
final class Cmd {

    final RedisEngine engine;
    final RedisConnection conn;
    final RedisNode node;
    final List<String> args;

    Cmd(RedisEngine engine, RedisConnection conn, RedisNode node, List<String> args) {
        this.engine = engine;
        this.conn = conn;
        this.node = node;
        this.args = args;
    }

    String cmd() {
        return args.get(0).toUpperCase(Locale.ROOT);
    }

    String name() {
        return cmd();
    }

    int size() {
        return args.size();
    }

    int db() {
        return conn.db;
    }

    String arg(int index) {
        return index < args.size() ? args.get(index) : null;
    }

    String argOr(int index, String defaultValue) {
        String value = arg(index);
        return value == null ? defaultValue : value;
    }

    Long longArg(int index) {
        return index < args.size() ? RedisKeyUtil.toLong(args.get(index)) : null;
    }

    Integer intArg(int index) {
        Long value = longArg(index);
        if (value == null || value > Integer.MAX_VALUE || value < Integer.MIN_VALUE) {
            return null;
        }
        return value.intValue();
    }

    RespValue error(String message) {
        return RespValue.error(message);
    }

    RespValue wrongType() {
        return RespValue.error("WRONGTYPE Operation against a key holding the wrong kind of value");
    }

    RespValue ok() {
        return RespValue.ok();
    }

    RespValue wrongArity() {
        return RespValue.error("ERR wrong number of arguments for '" + cmd().toLowerCase(Locale.ROOT) + "' command");
    }

    byte[] bytesAt(int index) {
        return RedisKeyUtil.bytes(args.get(index));
    }

    RespValue syntaxError() {
        return RespValue.error("ERR syntax error");
    }

    RespValue notInteger() {
        return RespValue.error("ERR value is not an integer or out of range");
    }

    RespValue notFloat() {
        return RespValue.error("ERR value is not a valid float");
    }
}
