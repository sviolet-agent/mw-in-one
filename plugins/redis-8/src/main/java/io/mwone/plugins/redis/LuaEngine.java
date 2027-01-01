package io.mwone.plugins.redis;

import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.luaj.vm2.Globals;
import org.luaj.vm2.LuaClosure;
import org.luaj.vm2.LuaError;
import org.luaj.vm2.LuaString;
import org.luaj.vm2.LuaTable;
import org.luaj.vm2.LuaValue;
import org.luaj.vm2.Prototype;
import org.luaj.vm2.Varargs;
import org.luaj.vm2.lib.VarArgFunction;
import org.luaj.vm2.lib.jse.JsePlatform;

/**
 * Redis EVAL/EVALSHA engine on LuaJ. Each execution gets a fresh sandboxed globals table
 * with KEYS/ARGV, redis.*, cjson, struct and bit; compiled prototypes and the script cache
 * are shared. Lua always observes RESP2-style command replies.
 */
final class LuaEngine {

    private final RedisEngine engine;
    private final Map<String, Prototype> prototypes = new HashMap<>();
    private final Map<String, String> scripts = new HashMap<>();

    LuaEngine(RedisEngine engine) {
        this.engine = engine;
    }

    String load(String scriptIso) {
        String sha = RedisKeyUtil.sha1Hex(scriptIso);
        scripts.put(sha, scriptIso);
        return sha;
    }

    boolean exists(String sha) {
        return scripts.containsKey(sha.toLowerCase(Locale.ROOT));
    }

    void flush() {
        scripts.clear();
        prototypes.clear();
    }

    RespValue evalSha(Cmd c, String sha, List<String> keys, List<String> argv) {
        String script = scripts.get(sha.toLowerCase(Locale.ROOT));
        if (script == null) {
            return RespValue.error("NOSCRIPT No matching script. Please use EVAL.");
        }
        return eval(c, script, keys, argv);
    }

    RespValue eval(Cmd c, String scriptIso, List<String> keys, List<String> argv) {
        Prototype prototype = prototypes.get(scriptIso);
        if (prototype == null) {
            try {
                String source = new String(RedisKeyUtil.bytes(scriptIso), StandardCharsets.UTF_8);
                Globals compiler = JsePlatform.standardGlobals();
                prototype = compiler.compilePrototype(new StringReader(source), "=user_script");
                prototypes.put(scriptIso, prototype);
            } catch (LuaError e) {
                return RespValue.error("ERR Error compiling script (new function): " + cleanMessage(e.getMessage()));
            } catch (Exception e) {
                return RespValue.error("ERR Error compiling script (new function): " + cleanMessage(e.getMessage()));
            }
        }
        try {
            Globals globals = createGlobals(c);
            globals.set("KEYS", stringTable(keys));
            globals.set("ARGV", stringTable(argv));
            LuaClosure closure = new LuaClosure(prototype, globals);
            LuaValue result = closure.call();
            return luaToResp(result);
        } catch (LuaError e) {
            return RespValue.error("ERR Error running script: " + cleanMessage(e.getMessage()));
        } catch (RuntimeException e) {
            return RespValue.error("ERR Error running script: " + cleanMessage(e.getMessage()));
        }
    }

    private static String cleanMessage(String message) {
        if (message == null) {
            return "unknown error";
        }
        int newline = message.indexOf('\n');
        String first = newline >= 0 ? message.substring(0, newline) : message;
        return first.replace('\r', ' ').trim();
    }

    private Globals createGlobals(Cmd c) {
        Globals globals = JsePlatform.standardGlobals();
        for (String unsafe : List.of("os", "io", "package", "luajava", "debug", "dofile", "loadfile", "require")) {
            globals.set(unsafe, LuaValue.NIL);
        }
        LuaTable tableLib = globals.get("table").checktable();
        tableLib.set("getn", new VarArgFunction() {
            @Override
            public Varargs invoke(Varargs args) {
                return LuaValue.valueOf(args.arg(1).checktable().rawlen());
            }
        });
        if (globals.get("unpack").isnil()) {
            LuaValue unpack = tableLib.get("unpack");
            if (!unpack.isnil()) {
                globals.set("unpack", unpack);
            }
        }
        StructLib.install(globals);
        CjsonLib.install(globals);
        BitLib.install(globals);
        installRedis(globals, c);
        return globals;
    }

    private static LuaTable stringTable(List<String> values) {
        LuaTable table = new LuaTable();
        for (int i = 0; i < values.size(); i++) {
            table.set(i + 1, LuaString.valueOf(RedisKeyUtil.bytes(values.get(i))));
        }
        return table;
    }

    private void installRedis(Globals globals, Cmd c) {
        LuaTable redis = new LuaTable();
        redis.set("call", new VarArgFunction() {
            @Override
            public Varargs invoke(Varargs args) {
                return redisCall(c, args, true);
            }
        });
        redis.set("pcall", new VarArgFunction() {
            @Override
            public Varargs invoke(Varargs args) {
                return redisCall(c, args, false);
            }
        });
        redis.set("error_reply", new VarArgFunction() {
            @Override
            public Varargs invoke(Varargs args) {
                return errorOrStatusTable("err", luaStringArg(args.arg(1)));
            }
        });
        redis.set("status_reply", new VarArgFunction() {
            @Override
            public Varargs invoke(Varargs args) {
                return errorOrStatusTable("ok", luaStringArg(args.arg(1)));
            }
        });
        redis.set("sha1hex", new VarArgFunction() {
            @Override
            public Varargs invoke(Varargs args) {
                String value = luaStringArg(args.arg(1));
                return LuaString.valueOf(RedisKeyUtil.sha1Hex(value));
            }
        });
        redis.set("replicate_commands", new VarArgFunction() {
            @Override
            public Varargs invoke(Varargs args) {
                return LuaValue.TRUE;
            }
        });
        redis.set("set_repl", new VarArgFunction() {
            @Override
            public Varargs invoke(Varargs args) {
                return LuaValue.NIL;
            }
        });
        redis.set("log", new VarArgFunction() {
            @Override
            public Varargs invoke(Varargs args) {
                return LuaValue.NIL;
            }
        });
        redis.set("breakpoint", new VarArgFunction() {
            @Override
            public Varargs invoke(Varargs args) {
                return LuaValue.FALSE;
            }
        });
        redis.set("debug", new VarArgFunction() {
            @Override
            public Varargs invoke(Varargs args) {
                return LuaValue.NIL;
            }
        });
        redis.set("setresp", new VarArgFunction() {
            @Override
            public Varargs invoke(Varargs args) {
                return LuaValue.NIL;
            }
        });
        globals.set("redis", redis);
    }

    private static LuaTable errorOrStatusTable(String key, String value) {
        LuaTable table = new LuaTable();
        table.set(key, LuaString.valueOf(RedisKeyUtil.bytes(value)));
        return table;
    }

    private Varargs redisCall(Cmd c, Varargs args, boolean raiseOnError) {
        int count = args.narg();
        if (count < 1) {
            throw new LuaError("Please specify at least one argument for redis.call()");
        }
        List<String> commandArgs = new ArrayList<>(count);
        for (int i = 1; i <= count; i++) {
            commandArgs.add(luaStringArg(args.arg(i)));
        }
        RespValue reply = engine.executeFromLua(c.conn, c.node, commandArgs);
        if (reply == null) {
            reply = RespValue.error("ERR command produced no reply inside script");
        }
        if (reply.isErrorReply()) {
            if (raiseOnError) {
                throw new LuaError(reply.errorMessage());
            }
            LuaTable table = new LuaTable();
            table.set("err", LuaString.valueOf(reply.errorMessage().getBytes(StandardCharsets.UTF_8)));
            return table;
        }
        return respToLua(reply);
    }

    private static String luaStringArg(LuaValue value) {
        if (value.isstring()) {
            LuaString string = value.checkstring();
            return RedisKeyUtil.str(string.m_bytes, string.m_offset, string.m_length);
        }
        if (value.isnumber()) {
            return value.tojstring();
        }
        throw new LuaError("Lua redis lib command arguments must be strings or integers");
    }

    private static LuaValue respToLua(RespValue reply) {
        if (reply.isSimpleReply()) {
            LuaTable table = new LuaTable();
            table.set("ok", LuaString.valueOf(reply.simpleText().getBytes(StandardCharsets.UTF_8)));
            return table;
        }
        if (reply.isErrorReply()) {
            LuaTable table = new LuaTable();
            table.set("err", LuaString.valueOf(reply.errorMessage().getBytes(StandardCharsets.UTF_8)));
            return table;
        }
        if (reply.isIntegerReply()) {
            return LuaValue.valueOf(reply.integerValue());
        }
        if (reply.isBulkReply()) {
            return LuaString.valueOf(reply.bulkBytes());
        }
        if (reply.isDoubleReply()) {
            return LuaString.valueOf(RedisKeyUtil.formatDouble(reply.doubleNumber()));
        }
        if (reply.isBooleanReply()) {
            return reply.integerValue() == 0 ? LuaValue.FALSE : LuaValue.TRUE;
        }
        if (reply.isNull()) {
            return LuaValue.FALSE;
        }
        if (reply.isAggregate()) {
            List<RespValue> elements = reply.elements();
            LuaTable table = new LuaTable();
            for (int i = 0; i < elements.size(); i++) {
                table.set(i + 1, respToLua(elements.get(i)));
            }
            return table;
        }
        return LuaValue.FALSE;
    }

    private static RespValue luaToResp(LuaValue value) {
        if (value.isnil()) {
            return RespValue.nullBulk();
        }
        if (CjsonLib.isNull(value)) {
            return RespValue.nullBulk();
        }
        if (value.isboolean()) {
            return value.toboolean() ? RespValue.integer(1) : RespValue.nullBulk();
        }
        if (value.isnumber()) {
            return RespValue.integer((long) value.todouble());
        }
        if (value.isstring()) {
            LuaString string = value.checkstring();
            byte[] bytes = new byte[string.m_length];
            System.arraycopy(string.m_bytes, string.m_offset, bytes, 0, string.m_length);
            return RespValue.bulk(bytes);
        }
        if (value.istable()) {
            LuaTable table = value.checktable();
            LuaValue ok = table.get("ok");
            if (ok.isstring()) {
                return RespValue.simple(luaBytesIso(ok.checkstring()));
            }
            LuaValue err = table.get("err");
            if (err.isstring()) {
                return RespValue.error(luaBytesIso(err.checkstring()));
            }
            int length = table.rawlen();
            if (length <= 0) {
                return RespValue.array();
            }
            List<RespValue> items = new ArrayList<>(length);
            for (int i = 1; i <= length; i++) {
                items.add(luaToResp(table.get(i)));
            }
            return RespValue.array(items);
        }
        return RespValue.nullBulk();
    }

    private static String luaBytesIso(LuaString string) {
        return RedisKeyUtil.str(string.m_bytes, string.m_offset, string.m_length);
    }
}
