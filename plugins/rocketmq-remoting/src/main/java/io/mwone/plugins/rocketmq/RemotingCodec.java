package io.mwone.plugins.rocketmq;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * Minimal RocketMQ Remoting (JSON header + raw body) wire codec for the classic 4.x/5.x client
 * protocol.
 */
final class RemotingCodec {

    static final ObjectMapper MAPPER = new ObjectMapper();

    static final int FLAG_RESPONSE = 1;
    static final int FLAG_ONEWAY = 2;

    static final int RESPONSE_SUCCESS = 0;
    static final int RESPONSE_SYSTEM_ERROR = 1;
    static final int RESPONSE_SYSTEM_BUSY = 2;
    static final int RESPONSE_REQUEST_CODE_NOT_SUPPORTED = 3;
    static final int RESPONSE_TOPIC_NOT_EXIST = 17;
    static final int RESPONSE_PULL_NOT_FOUND = 19;
    static final int RESPONSE_PULL_RETRY_IMMEDIATELY = 20;
    static final int RESPONSE_PULL_OFFSET_MOVED = 21;
    static final int RESPONSE_QUERY_NOT_FOUND = 22;
    static final int RESPONSE_SUBSCRIPTION_PARSE_FAILED = 23;
    static final int RESPONSE_INVALID_PARAMETER = 29;

    private RemotingCodec() {
    }

    record Request(int code, int opaque, int version, int flag, String language,
                   Map<String, String> extFields, byte[] body) {
        boolean oneway() {
            return (flag & FLAG_ONEWAY) != 0;
        }
    }

    record Response(int code, String remark, Map<String, String> extFields, byte[] body) {
        static Response ok(Map<String, String> extFields, byte[] body) {
            return new Response(RESPONSE_SUCCESS, null, extFields == null ? Map.of() : extFields, body);
        }

        static Response error(int code, String remark) {
            return new Response(code, remark, Map.of(), null);
        }

        static Response error(int code, String remark, Map<String, String> extFields) {
            return new Response(code, remark, extFields == null ? Map.of() : extFields, null);
        }
    }

    static Request parseRequest(byte[] payload) {
        if (payload == null || payload.length < 4) {
            throw new IllegalArgumentException("empty remoting frame");
        }
        int oriHeaderLen = readInt(payload, 0);
        int headerLen = oriHeaderLen & 0xFFFFFF;
        int serializeType = (oriHeaderLen >>> 24) & 0xFF;
        if (serializeType != 0) {
            throw new IllegalArgumentException("unsupported remoting serialize type " + serializeType);
        }
        if (headerLen <= 0 || 4 + headerLen > payload.length) {
            throw new IllegalArgumentException("bad remoting header length " + headerLen);
        }
        byte[] headerBytes = new byte[headerLen];
        System.arraycopy(payload, 4, headerBytes, 0, headerLen);
        JsonNode header;
        try {
            header = MAPPER.readTree(headerBytes);
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("bad remoting header JSON", e);
        }
        if (header == null || !header.isObject()) {
            throw new IllegalArgumentException("remoting header is not a JSON object");
        }
        int code = intField(header, "code", 0);
        int opaque = intField(header, "opaque", 0);
        int version = intField(header, "version", 0);
        int flag = intField(header, "flag", 0);
        String language = textField(header, "language", "JAVA");
        Map<String, String> extFields = new LinkedHashMap<>();
        JsonNode ext = header.get("extFields");
        if (ext != null && ext.isObject()) {
            for (Map.Entry<String, JsonNode> e : ext.properties()) {
                JsonNode value = e.getValue();
                if (value != null && !value.isNull()) {
                    extFields.put(e.getKey(), value.asString());
                }
            }
        }
        int bodyLen = payload.length - 4 - headerLen;
        byte[] body = bodyLen > 0 ? new byte[bodyLen] : new byte[0];
        if (bodyLen > 0) {
            System.arraycopy(payload, 4 + headerLen, body, 0, bodyLen);
        }
        return new Request(code, opaque, version, flag, language, extFields, body);
    }

    static byte[] encodeResponse(int opaque, int version, Response response) {
        Map<String, Object> header = new LinkedHashMap<>();
        header.put("code", response.code());
        header.put("language", "JAVA");
        header.put("version", version);
        header.put("opaque", opaque);
        header.put("flag", FLAG_RESPONSE);
        if (response.remark() != null && !response.remark().isEmpty()) {
            header.put("remark", response.remark());
        }
        if (response.extFields() != null && !response.extFields().isEmpty()) {
            header.put("extFields", response.extFields());
        }
        byte[] headerBytes = MAPPER.writeValueAsBytes(header);
        byte[] body = response.body() == null ? new byte[0] : response.body();
        ByteArrayOutputStream out = new ByteArrayOutputStream(8 + headerBytes.length + body.length);
        writeInt(out, 4 + headerBytes.length + body.length);
        writeInt(out, headerBytes.length);
        out.write(headerBytes, 0, headerBytes.length);
        out.write(body, 0, body.length);
        return out.toByteArray();
    }

    static String ext(Request request, String key) {
        return request.extFields().get(key);
    }

    static Integer extInt(Request request, String key) {
        String v = ext(request, key);
        if (v == null || v.isBlank()) {
            return null;
        }
        try {
            return Integer.valueOf(v.trim());
        } catch (NumberFormatException e) {
            return null;
        }
    }

    static Long extLong(Request request, String key) {
        String v = ext(request, key);
        if (v == null || v.isBlank()) {
            return null;
        }
        try {
            return Long.valueOf(v.trim());
        } catch (NumberFormatException e) {
            return null;
        }
    }

    static boolean extBool(Request request, String key) {
        String v = ext(request, key);
        return v != null && Boolean.parseBoolean(v.trim());
    }

    static byte[] jsonBytes(Object value) {
        try {
            return MAPPER.writeValueAsBytes(value);
        } catch (RuntimeException e) {
            throw new IllegalStateException("Cannot serialize remoting JSON", e);
        }
    }

    static JsonNode jsonTree(byte[] body) {
        try {
            return MAPPER.readTree(body);
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("bad JSON body", e);
        }
    }

    static String text(JsonNode node, String field) {
        if (node == null) {
            return null;
        }
        JsonNode v = node.get(field);
        return v == null || v.isNull() ? null : v.asString();
    }

    static String mapString(Map<String, String> ext, String... keys) {
        if (ext == null) {
            return null;
        }
        for (String key : keys) {
            String v = ext.get(key);
            if (v != null && !v.isBlank()) {
                return v;
            }
        }
        return null;
    }

    static Integer mapInt(Map<String, String> ext, String... keys) {
        String v = mapString(ext, keys);
        if (v == null) {
            return null;
        }
        try {
            return Integer.valueOf(v.trim());
        } catch (NumberFormatException e) {
            return null;
        }
    }

    static Long mapLong(Map<String, String> ext, String... keys) {
        String v = mapString(ext, keys);
        if (v == null) {
            return null;
        }
        try {
            return Long.valueOf(v.trim());
        } catch (NumberFormatException e) {
            return null;
        }
    }

    /** Reads a 24-bit-trimmed header length or arbitrary big-endian int. */
    static int readInt(byte[] data, int offset) {
        return ((data[offset] & 0xFF) << 24) | ((data[offset + 1] & 0xFF) << 16)
                | ((data[offset + 2] & 0xFF) << 8) | (data[offset + 3] & 0xFF);
    }

    static long readLong(byte[] data, int offset) {
        return ((long) readInt(data, offset) << 32) | (readInt(data, offset + 4) & 0xFFFFFFFFL);
    }

    static void writeInt(ByteArrayOutputStream out, int v) {
        out.write((v >>> 24) & 0xFF);
        out.write((v >>> 16) & 0xFF);
        out.write((v >>> 8) & 0xFF);
        out.write(v & 0xFF);
    }

    static byte[] utf8(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    static String utf8(byte[] b) {
        return b == null ? "" : new String(b, StandardCharsets.UTF_8);
    }

    private static int intField(JsonNode node, String field, int defaultValue) {
        JsonNode v = node.get(field);
        if (v == null || v.isNull()) {
            return defaultValue;
        }
        if (v.isNumber()) {
            return v.asInt();
        }
        try {
            return Integer.parseInt(v.asString().trim());
        } catch (RuntimeException e) {
            return defaultValue;
        }
    }

    private static String textField(JsonNode node, String field, String defaultValue) {
        JsonNode v = node.get(field);
        return v == null || v.isNull() ? defaultValue : v.asString();
    }
}
