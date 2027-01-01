package io.mwone.plugins.redis;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.luaj.vm2.LuaError;
import org.luaj.vm2.LuaString;
import org.luaj.vm2.LuaTable;
import org.luaj.vm2.LuaValue;
import org.luaj.vm2.Varargs;
import org.luaj.vm2.lib.VarArgFunction;

/**
 * Redis Lua {@code struct} library subset (pack/unpack/size) implemented in Java for LuaJ.
 * Native sizes follow 64-bit Linux: char=1, short=2, int=4, long/size_t=8, float=4, double=8.
 */
final class StructLib {

    private StructLib() {
    }

    static void install(LuaTable globals) {
        LuaTable lib = new LuaTable();
        lib.set("pack", new VarArgFunction() {
            @Override
            public Varargs invoke(Varargs args) {
                return pack(args);
            }
        });
        lib.set("unpack", new VarArgFunction() {
            @Override
            public Varargs invoke(Varargs args) {
                return unpack(args);
            }
        });
        lib.set("size", new VarArgFunction() {
            @Override
            public Varargs invoke(Varargs args) {
                return LuaValue.valueOf(size(args.arg(1).checkstring()));
            }
        });
        globals.set("struct", lib);
    }

    private static final class FormatParser {
        final String format;
        int index;
        boolean littleEndian = true;

        FormatParser(String format) {
            this.format = format;
        }

        int nextOption() {
            while (index < format.length()) {
                char c = format.charAt(index++);
                if (c == ' ') {
                    continue;
                }
                if (c == '<') {
                    littleEndian = true;
                    continue;
                }
                if (c == '>') {
                    littleEndian = false;
                    continue;
                }
                if (c == '!') {
                    while (index < format.length() && Character.isDigit(format.charAt(index))) {
                        index++;
                    }
                    continue;
                }
                return c;
            }
            return -1;
        }

        int readNumber(int defaultValue) {
            int start = index;
            while (index < format.length() && Character.isDigit(format.charAt(index))) {
                index++;
            }
            if (start == index) {
                return defaultValue;
            }
            return Integer.parseInt(format.substring(start, index));
        }
    }

    private static int typeSize(FormatParser p, char opt) {
        return switch (opt) {
            case 'b', 'B', 'x' -> 1;
            case 'h', 'H' -> 2;
            case 'l', 'L', 'T' -> 8;
            case 'f' -> 4;
            case 'd' -> 8;
            case 'i', 'I' -> p.readNumber(4);
            case 'c' -> p.readNumber(1);
            case 's' -> 0;
            default -> throw new LuaError("invalid format option '" + opt + "'");
        };
    }

    private static Varargs pack(Varargs args) {
        FormatParser parser = new FormatParser(args.arg(1).checkstring().tojstring());
        int argIndex = 2;
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        int opt;
        while ((opt = parser.nextOption()) != -1) {
            char type = (char) opt;
            int size = typeSize(parser, type);
            switch (type) {
                case 'b', 'B', 'h', 'H', 'l', 'L', 'T', 'i', 'I' -> {
                    long value = (long) args.arg(argIndex++).checkdouble();
                    writeInteger(out, value, size, parser.littleEndian);
                }
                case 'f' -> {
                    float value = (float) args.arg(argIndex++).checkdouble();
                    writeInteger(out, Float.floatToIntBits(value) & 0xFFFFFFFFL, 4, parser.littleEndian);
                }
                case 'd' -> {
                    double value = args.arg(argIndex++).checkdouble();
                    writeInteger(out, Double.doubleToLongBits(value), 8, parser.littleEndian);
                }
                case 'x' -> out.write(0);
                case 'c', 's' -> {
                    LuaString string = args.arg(argIndex++).checkstring();
                    int len = type == 'c' && size == 0 ? string.m_length : size;
                    if (string.m_length < len) {
                        throw new LuaError("string too short");
                    }
                    out.write(string.m_bytes, string.m_offset, len);
                    if (type == 's') {
                        out.write(0);
                    }
                }
                default -> throw new LuaError("invalid format option '" + type + "'");
            }
        }
        return LuaString.valueOf(out.toByteArray());
    }

    private static Varargs unpack(Varargs args) {
        FormatParser parser = new FormatParser(args.arg(1).checkstring().tojstring());
        LuaString data = args.arg(2).checkstring();
        byte[] bytes = new byte[data.m_length];
        System.arraycopy(data.m_bytes, data.m_offset, bytes, 0, data.m_length);
        int pos = args.narg() >= 3 && !args.arg(3).isnil() ? args.arg(3).checkint() - 1 : 0;
        if (pos < 0) {
            throw new LuaError("offset must be 1 or greater");
        }
        List<LuaValue> results = new ArrayList<>();
        int opt;
        while ((opt = parser.nextOption()) != -1) {
            char type = (char) opt;
            int size = typeSize(parser, type);
            int byteOffset = 0;
            switch (type) {
                case 'b', 'B', 'h', 'H', 'l', 'L', 'T', 'i', 'I' -> {
                    if (size <= 0 || size > 8) {
                        throw new LuaError("integral size out of range");
                    }
                    if (pos + size > bytes.length) {
                        throw new LuaError("data string too short");
                    }
                    long value = readInteger(bytes, pos, size, parser.littleEndian);
                    boolean signed = Character.isLowerCase(type);
                    if (signed && size < 8 && (value & (1L << (size * 8 - 1))) != 0) {
                        value |= -1L << (size * 8);
                    }
                    results.add(LuaValue.valueOf(value));
                    pos += size;
                }
                case 'f' -> {
                    if (pos + 4 > bytes.length) {
                        throw new LuaError("data string too short");
                    }
                    int bits = (int) readInteger(bytes, pos, 4, parser.littleEndian);
                    results.add(LuaValue.valueOf(Float.intBitsToFloat(bits)));
                    pos += 4;
                }
                case 'd' -> {
                    if (pos + 8 > bytes.length) {
                        throw new LuaError("data string too short");
                    }
                    double value = Double.longBitsToDouble(readInteger(bytes, pos, 8, parser.littleEndian));
                    results.add(LuaValue.valueOf(value));
                    pos += 8;
                }
                case 'x' -> {
                    if (pos + 1 > bytes.length) {
                        throw new LuaError("data string too short");
                    }
                    pos += 1;
                }
                case 'c' -> {
                    if (size == 0) {
                        if (results.isEmpty() || !results.get(results.size() - 1).isnumber()) {
                            throw new LuaError("format 'c0' needs a previous size");
                        }
                        size = (int) results.remove(results.size() - 1).checkdouble();
                    }
                    if (size < 0 || pos + size > bytes.length) {
                        throw new LuaError("data string too short");
                    }
                    results.add(LuaString.valueOf(bytes, pos, size));
                    pos += size;
                }
                case 's' -> {
                    int end = pos;
                    while (end < bytes.length && bytes[end] != 0) {
                        end++;
                    }
                    if (end >= bytes.length) {
                        throw new LuaError("unfinished string in data");
                    }
                    results.add(LuaString.valueOf(bytes, pos, end - pos));
                    pos = end + 1;
                }
                default -> throw new LuaError("invalid format option '" + type + "'");
            }
        }
        results.add(LuaValue.valueOf(pos + 1));
        return LuaValue.varargsOf(results.toArray(new LuaValue[0]));
    }

    private static long size(LuaString formatString) {
        FormatParser parser = new FormatParser(formatString.tojstring());
        int total = 0;
        int opt;
        while ((opt = parser.nextOption()) != -1) {
            char type = (char) opt;
            if (type == 's') {
                throw new LuaError("option 's' has no fixed size");
            }
            if (type == 'c') {
                int size = parser.readNumber(1);
                if (size == 0) {
                    throw new LuaError("option 'c0' has no fixed size");
                }
                total += size;
            } else {
                total += typeSize(parser, type);
            }
        }
        return total;
    }

    private static void writeInteger(ByteArrayOutputStream out, long value, int size, boolean littleEndian) {
        if (littleEndian) {
            for (int i = 0; i < size; i++) {
                out.write((int) ((value >>> (8 * i)) & 0xFF));
            }
        } else {
            for (int i = size - 1; i >= 0; i--) {
                out.write((int) ((value >>> (8 * i)) & 0xFF));
            }
        }
    }

    private static long readInteger(byte[] bytes, int pos, int size, boolean littleEndian) {
        long value = 0;
        if (littleEndian) {
            for (int i = size - 1; i >= 0; i--) {
                value = (value << 8) | (bytes[pos + i] & 0xFFL);
            }
        } else {
            for (int i = 0; i < size; i++) {
                value = (value << 8) | (bytes[pos + i] & 0xFFL);
            }
        }
        return value;
    }
}
