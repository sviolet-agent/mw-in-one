package io.mwone.plugins.redis;

import org.luaj.vm2.LuaTable;
import org.luaj.vm2.LuaValue;
import org.luaj.vm2.Varargs;
import org.luaj.vm2.lib.VarArgFunction;

/**
 * Redis Lua {@code bit} library (LuaBitOp subset) operating on 32-bit signed integers.
 */
final class BitLib {

    private BitLib() {
    }

    static void install(LuaTable globals) {
        LuaTable lib = new LuaTable();
        lib.set("tobit", unary((a, b) -> a));
        lib.set("bnot", unary((a, b) -> ~a));
        lib.set("band", variadic((vals) -> {
            int result = -1;
            for (int v : vals) {
                result &= v;
            }
            return result;
        }));
        lib.set("bor", variadic((vals) -> {
            int result = 0;
            for (int v : vals) {
                result |= v;
            }
            return result;
        }));
        lib.set("bxor", variadic((vals) -> {
            int result = 0;
            for (int v : vals) {
                result ^= v;
            }
            return result;
        }));
        lib.set("lshift", binary((a, b) -> a << (b & 31)));
        lib.set("rshift", binary((a, b) -> a >>> (b & 31)));
        lib.set("arshift", binary((a, b) -> a >> (b & 31)));
        lib.set("rol", binary((a, b) -> {
            int shift = b & 31;
            return Integer.rotateLeft(a, shift);
        }));
        lib.set("ror", binary((a, b) -> {
            int shift = b & 31;
            return Integer.rotateRight(a, shift);
        }));
        lib.set("bswap", unary((a, b) -> Integer.reverseBytes(a)));
        lib.set("tohex", new VarArgFunction() {
            @Override
            public Varargs invoke(Varargs args) {
                int value = toInt(args.arg(1));
                int digits = args.narg() >= 2 && !args.arg(2).isnil() ? args.arg(2).checkint() : 8;
                if (digits < 1 || digits > 8) {
                    throw new org.luaj.vm2.LuaError("hexadecimal string too long");
                }
                String hex = Long.toHexString(value & 0xFFFFFFFFL);
                while (hex.length() < digits) {
                    hex = "0" + hex;
                }
                return LuaValue.valueOf(hex.substring(hex.length() - digits));
            }
        });
        globals.set("bit", lib);
    }

    private interface Unary {
        int apply(int a, int b);
    }

    private interface Binary {
        int apply(int a, int b);
    }

    private interface Variadic {
        int apply(int[] values);
    }

    private static VarArgFunction unary(Unary op) {
        return new VarArgFunction() {
            @Override
            public Varargs invoke(Varargs args) {
                return LuaValue.valueOf(op.apply(toInt(args.arg(1)), 0));
            }
        };
    }

    private static VarArgFunction binary(Binary op) {
        return new VarArgFunction() {
            @Override
            public Varargs invoke(Varargs args) {
                return LuaValue.valueOf(op.apply(toInt(args.arg(1)), toInt(args.arg(2))));
            }
        };
    }

    private static VarArgFunction variadic(Variadic op) {
        return new VarArgFunction() {
            @Override
            public Varargs invoke(Varargs args) {
                if (args.narg() == 0) {
                    throw new org.luaj.vm2.LuaError("number expected, got no value");
                }
                int[] values = new int[args.narg()];
                for (int i = 0; i < values.length; i++) {
                    values[i] = toInt(args.arg(i + 1));
                }
                return LuaValue.valueOf(op.apply(values));
            }
        };
    }

    private static int toInt(LuaValue value) {
        return (int) (long) value.checkdouble();
    }
}