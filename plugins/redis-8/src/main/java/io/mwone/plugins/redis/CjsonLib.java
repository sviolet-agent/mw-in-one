package io.mwone.plugins.redis;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.luaj.vm2.LuaError;
import org.luaj.vm2.LuaString;
import org.luaj.vm2.LuaTable;
import org.luaj.vm2.LuaUserdata;
import org.luaj.vm2.LuaValue;
import org.luaj.vm2.Varargs;
import org.luaj.vm2.lib.VarArgFunction;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * Redis Lua {@code cjson} subset (encode/decode/null) backed by Jackson 3.
 */
final class CjsonLib {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final LuaValue NULL = new LuaUserdata(new Object());

    private CjsonLib() {
    }

    static void install(LuaTable globals) {
        LuaTable lib = new LuaTable();
        lib.set("null", NULL);
        lib.set("decode", new VarArgFunction() {
            @Override
            public Varargs invoke(Varargs args) {
                return decode(args.arg(1).checkstring());
            }
        });
        lib.set("encode", new VarArgFunction() {
            @Override
            public Varargs invoke(Varargs args) {
                return encode(args.arg(1));
            }
        });
        globals.set("cjson", lib);
    }

    static boolean isNull(LuaValue value) {
        return value == NULL;
    }

    private static LuaValue decode(LuaString string) {
        String json = new String(string.m_bytes, string.m_offset, string.m_length, java.nio.charset.StandardCharsets.UTF_8);
        JsonNode root;
        try {
            root = MAPPER.readTree(json);
        } catch (Exception e) {
            throw new LuaError("Expected value but found invalid token at character 0");
        }
        return toLua(root);
    }

    private static LuaValue toLua(JsonNode node) {
        if (node == null || node.isNull() || node.isMissingNode()) {
            return NULL;
        }
        if (node.isObject()) {
            LuaTable table = new LuaTable();
            for (Map.Entry<String, JsonNode> entry : node.properties()) {
                table.set(entry.getKey(), toLua(entry.getValue()));
            }
            return table;
        }
        if (node.isArray()) {
            LuaTable table = new LuaTable();
            int index = 1;
            for (JsonNode child : node) {
                table.set(index++, toLua(child));
            }
            return table;
        }
        if (node.isTextual()) {
            return LuaString.valueOf(node.asString());
        }
        if (node.isBoolean()) {
            return LuaValue.valueOf(node.booleanValue());
        }
        if (node.isNumber()) {
            if (node.isIntegralNumber()) {
                return LuaValue.valueOf(node.asLong());
            }
            return LuaValue.valueOf(node.asDouble());
        }
        return LuaString.valueOf(node.toString());
    }

    private static LuaString encode(LuaValue value) {
        Object javaValue = toJava(value);
        try {
            return LuaString.valueOf(MAPPER.writeValueAsString(javaValue));
        } catch (Exception e) {
            throw new LuaError("Cannot serialise to json: " + e.getMessage());
        }
    }

    private static Object toJava(LuaValue value) {
        if (value.isnil()) {
            return null;
        }
        if (isNull(value)) {
            return null;
        }
        if (value.isboolean()) {
            return value.toboolean();
        }
        if (value.isnumber()) {
            double d = value.todouble();
            if (Double.isNaN(d) || Double.isInfinite(d)) {
                throw new LuaError("Cannot serialise number: must not be NaN or Infinity");
            }
            if (value.isint()) {
                long l = value.tolong();
                return l >= Integer.MIN_VALUE && l <= Integer.MAX_VALUE ? (Object) (int) l : (Object) l;
            }
            if (d == Math.rint(d) && Math.abs(d) < 1e15) {
                return (long) d;
            }
            return d;
        }
        if (value.isstring()) {
            LuaString string = value.checkstring();
            return new String(string.m_bytes, string.m_offset, string.m_length, java.nio.charset.StandardCharsets.UTF_8);
        }
        if (value.istable()) {
            LuaTable table = value.checktable();
            LuaValue[] keys = table.keys();
            boolean array = keys.length == 0 ? false : isArrayKeys(keys, table.rawlen());
            if (array) {
                List<Object> list = new ArrayList<>();
                int length = table.rawlen();
                for (int i = 1; i <= length; i++) {
                    list.add(toJava(table.get(i)));
                }
                return list;
            }
            List<LuaValue> sortedKeys = new ArrayList<>(List.of(keys));
            sortedKeys.sort(Comparator.comparing(LuaValue::tojstring));
            Map<String, Object> object = new LinkedHashMap<>();
            for (LuaValue key : sortedKeys) {
                if (!key.isstring()) {
                    throw new LuaError("Cannot serialise table: table key must be a string or number");
                }
                object.put(key.checkstring().tojstring(), toJava(table.get(key)));
            }
            return object;
        }
        throw new LuaError("Cannot serialise value of type " + value.typename());
    }

    private static boolean isArrayKeys(LuaValue[] keys, int length) {
        if (length == 0 || keys.length != length) {
            return false;
        }
        for (LuaValue key : keys) {
            if (!key.isint()) {
                return false;
            }
            int index = key.toint();
            if (index < 1 || index > length) {
                return false;
            }
        }
        return true;
    }
}