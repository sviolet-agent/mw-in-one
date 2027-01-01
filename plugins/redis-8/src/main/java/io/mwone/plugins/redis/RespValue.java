package io.mwone.plugins.redis;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Minimal RESP2/RESP3 reply model shared by every Redis command. Replies are encoded with the
 * protocol version negotiated per connection ({@code HELLO 2} / {@code HELLO 3}).
 */
final class RespValue {

    private enum Kind {
        SIMPLE, ERROR, INTEGER, BULK, NULL_BULK, NULL_ARRAY, ARRAY, MAP, SET, DOUBLE, BOOLEAN, PUSH
    }

    private static final RespValue NULL_BULK = new RespValue(Kind.NULL_BULK, null, null, 0, 0, null);
    private static final RespValue NULL_ARRAY = new RespValue(Kind.NULL_ARRAY, null, null, 0, 0, null);
    private static final RespValue NO_REPLY = new RespValue(Kind.NULL_BULK, null, null, 0, 0, null);
    private static final RespValue OK = simple("OK");

    private final Kind kind;
    private final String text;
    private final byte[] bytes;
    private final long number;
    private final double doubleValue;
    private final List<RespValue> items;

    private RespValue(Kind kind, String text, byte[] bytes, long number, double doubleValue, List<RespValue> items) {
        this.kind = kind;
        this.text = text;
        this.bytes = bytes;
        this.number = number;
        this.doubleValue = doubleValue;
        this.items = items;
    }

    static RespValue simple(String value) {
        return new RespValue(Kind.SIMPLE, value, null, 0, 0, null);
    }

    static RespValue ok() {
        return OK;
    }

    /** Marker returned by commands that already wrote their reply asynchronously. */
    static RespValue noReply() {
        return NO_REPLY;
    }

    static boolean isNoReply(RespValue value) {
        return value == NO_REPLY;
    }

    static RespValue error(String message) {
        return new RespValue(Kind.ERROR, message, null, 0, 0, null);
    }

    static RespValue integer(long value) {
        return new RespValue(Kind.INTEGER, null, null, value, 0, null);
    }

    static RespValue bulk(String value) {
        return new RespValue(Kind.BULK, null, RedisKeyUtil.bytes(value), 0, 0, null);
    }

    static RespValue bulk(byte[] value) {
        return new RespValue(Kind.BULK, null, value, 0, 0, null);
    }

    static RespValue bulkOrNull(String value) {
        return value == null ? NULL_BULK : bulk(value);
    }

    static RespValue bulkOrNull(byte[] value) {
        return value == null ? NULL_BULK : bulk(value);
    }

    static RespValue nullBulk() {
        return NULL_BULK;
    }

    static RespValue nullArray() {
        return NULL_ARRAY;
    }

    static RespValue array(RespValue... values) {
        return new RespValue(Kind.ARRAY, null, null, 0, 0, List.of(values));
    }

    static RespValue array(List<RespValue> values) {
        return new RespValue(Kind.ARRAY, null, null, 0, 0, List.copyOf(values));
    }

    static RespValue strings(Collection<String> values) {
        List<RespValue> items = new ArrayList<>(values.size());
        for (String value : values) {
            items.add(bulk(value));
        }
        return array(items);
    }

    static RespValue map(Map<String, RespValue> entries) {
        List<RespValue> items = new ArrayList<>(entries.size() * 2);
        for (Map.Entry<String, RespValue> entry : entries.entrySet()) {
            items.add(bulk(entry.getKey()));
            items.add(entry.getValue());
        }
        return new RespValue(Kind.MAP, null, null, 0, 0, items);
    }

    static RespValue set(List<RespValue> values) {
        return new RespValue(Kind.SET, null, null, 0, 0, List.copyOf(values));
    }

    static RespValue doubleValue(double value) {
        return new RespValue(Kind.DOUBLE, null, null, 0, value, null);
    }

    static RespValue bool(boolean value) {
        return new RespValue(Kind.BOOLEAN, null, null, value ? 1 : 0, 0, null);
    }

    static RespValue push(List<RespValue> values) {
        return new RespValue(Kind.PUSH, null, null, 0, 0, List.copyOf(values));
    }

    boolean isError() {
        return kind == Kind.ERROR;
    }

    String errorMessage() {
        return text;
    }

    boolean isNull() {
        return kind == Kind.NULL_BULK || kind == Kind.NULL_ARRAY;
    }

    boolean isSimpleReply() {
        return kind == Kind.SIMPLE;
    }

    boolean isErrorReply() {
        return kind == Kind.ERROR;
    }

    boolean isIntegerReply() {
        return kind == Kind.INTEGER;
    }

    boolean isBulkReply() {
        return kind == Kind.BULK && bytes != null;
    }

    boolean isAggregate() {
        return kind == Kind.ARRAY || kind == Kind.SET || kind == Kind.MAP || kind == Kind.PUSH;
    }

    boolean isDoubleReply() {
        return kind == Kind.DOUBLE;
    }

    boolean isBooleanReply() {
        return kind == Kind.BOOLEAN;
    }

    String simpleText() {
        return text;
    }

    long integerValue() {
        return number;
    }

    byte[] bulkBytes() {
        return bytes;
    }

    double doubleNumber() {
        return doubleValue;
    }

    List<RespValue> elements() {
        return items == null ? List.of() : items;
    }

    byte[] encode(int proto) {
        ByteArrayOutputStream out = new ByteArrayOutputStream(64);
        write(out, proto);
        return out.toByteArray();
    }

    private void write(ByteArrayOutputStream out, int proto) {
        switch (kind) {
            case SIMPLE -> writeLine(out, '+', text);
            case ERROR -> writeLine(out, '-', text);
            case INTEGER -> writeLine(out, ':', Long.toString(number));
            case BULK -> {
                byte[] data = bytes == null ? new byte[0] : bytes;
                writeHeader(out, '$', data.length);
                out.writeBytes(data);
                out.write('\r');
                out.write('\n');
            }
            case NULL_BULK -> {
                if (proto >= 3) {
                    out.write('_');
                    out.write('\r');
                    out.write('\n');
                } else {
                    out.writeBytes("$-1\r\n".getBytes(StandardCharsets.US_ASCII));
                }
            }
            case NULL_ARRAY -> {
                if (proto >= 3) {
                    out.write('_');
                    out.write('\r');
                    out.write('\n');
                } else {
                    out.writeBytes("*-1\r\n".getBytes(StandardCharsets.US_ASCII));
                }
            }
            case ARRAY -> {
                writeHeader(out, '*', items.size());
                writeItems(out, proto);
            }
            case SET -> {
                writeHeader(out, proto >= 3 ? '~' : '*', items.size());
                writeItems(out, proto);
            }
            case MAP -> {
                if (proto >= 3) {
                    writeHeader(out, '%', items.size() / 2);
                } else {
                    writeHeader(out, '*', items.size());
                }
                writeItems(out, proto);
            }
            case DOUBLE -> {
                String text = RedisKeyUtil.formatDouble(doubleValue);
                byte[] data = text.getBytes(StandardCharsets.US_ASCII);
                if (proto >= 3) {
                    out.write(',');
                    out.writeBytes(data);
                    out.write('\r');
                    out.write('\n');
                } else {
                    writeHeader(out, '$', data.length);
                    out.writeBytes(data);
                    out.write('\r');
                    out.write('\n');
                }
            }
            case BOOLEAN -> {
                if (proto >= 3) {
                    out.write(number == 0 ? '#' : '#');
                    out.write(number == 0 ? 'f' : 't');
                    out.write('\r');
                    out.write('\n');
                } else {
                    writeLine(out, ':', number == 0 ? "0" : "1");
                }
            }
            case PUSH -> {
                writeHeader(out, proto >= 3 ? '>' : '*', items.size());
                writeItems(out, proto);
            }
            default -> throw new IllegalStateException("Unexpected reply kind: " + kind);
        }
    }

    private void writeItems(ByteArrayOutputStream out, int proto) {
        for (RespValue item : items) {
            item.write(out, proto);
        }
    }

    private static void writeHeader(ByteArrayOutputStream out, char prefix, int length) {
        out.write(prefix);
        out.writeBytes(Integer.toString(length).getBytes(StandardCharsets.US_ASCII));
        out.write('\r');
        out.write('\n');
    }

    private static void writeLine(ByteArrayOutputStream out, char prefix, String text) {
        out.write(prefix);
        out.writeBytes(text.getBytes(StandardCharsets.UTF_8));
        out.write('\r');
        out.write('\n');
    }
}
