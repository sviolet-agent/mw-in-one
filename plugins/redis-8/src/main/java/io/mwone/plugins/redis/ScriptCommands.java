package io.mwone.plugins.redis;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * EVAL/EVALSHA/EVAL_RO/EVALSHA_RO and SCRIPT LOAD/EXISTS/FLUSH.
 */
final class ScriptCommands {

    private ScriptCommands() {
    }

    static RespValue handle(Cmd c) {
        switch (c.cmd()) {
            case "EVAL":
            case "EVAL_RO":
                return eval(c, false);
            case "EVALSHA":
            case "EVALSHA_RO":
                return eval(c, true);
            case "SCRIPT":
                return script(c);
            default:
                return null;
        }
    }

    private static RespValue eval(Cmd c, boolean sha) {
        if (c.size() < 3) {
            return c.wrongArity();
        }
        Integer numKeys = c.intArg(2);
        if (numKeys == null) {
            return c.notInteger();
        }
        if (numKeys < 0) {
            return c.error("ERR Number of keys can't be negative");
        }
        if (3 + numKeys > c.size()) {
            return c.error("ERR Number of keys can't be greater than number of args");
        }
        List<String> keys = new ArrayList<>(c.args.subList(3, 3 + numKeys));
        List<String> argv = c.size() > 3 + numKeys
                ? new ArrayList<>(c.args.subList(3 + numKeys, c.size())) : List.of();
        return sha ? c.engine.lua.evalSha(c, c.arg(1), keys, argv)
                : c.engine.lua.eval(c, c.arg(1), keys, argv);
    }

    private static RespValue script(Cmd c) {
        if (c.size() < 2) {
            return c.wrongArity();
        }
        String sub = c.arg(1).toUpperCase(Locale.ROOT);
        switch (sub) {
            case "LOAD": {
                if (c.size() != 3) {
                    return c.wrongArity();
                }
                return RespValue.bulk(c.engine.lua.load(c.arg(2)));
            }
            case "EXISTS": {
                List<RespValue> result = new ArrayList<>();
                for (int i = 2; i < c.size(); i++) {
                    result.add(RespValue.integer(c.engine.lua.exists(c.arg(i)) ? 1 : 0));
                }
                return RespValue.array(result);
            }
            case "FLUSH":
                if (c.size() > 3) {
                    return c.wrongArity();
                }
                if (c.size() == 3 && !"ASYNC".equalsIgnoreCase(c.arg(2)) && !"SYNC".equalsIgnoreCase(c.arg(2))) {
                    return c.error("ERR SCRIPT FLUSH only support SYNC|ASYNC option");
                }
                c.engine.lua.flush();
                return c.ok();
            case "KILL":
                return c.error("NOTBUSY No scripts in execution right now.");
            case "DEBUG":
                return c.error("ERR SCRIPT DEBUG is not supported by mw-in-one");
            default:
                return c.error("ERR Unknown SCRIPT subcommand or wrong number of arguments for '" + sub.toLowerCase(Locale.ROOT) + "'");
        }
    }
}