package io.mwone.plugins.redis;

import java.nio.charset.StandardCharsets;

/**
 * Byte-transparent helpers: keys, fields and values are carried as ISO-8859-1 strings so
 * arbitrary binary data survives a 1:1 byte-to-char mapping.
 */
final class RedisKeyUtil {

    private static final char[] HEX = "0123456789abcdef".toCharArray();

    private RedisKeyUtil() {
    }

    static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.ISO_8859_1);
    }

    static String str(byte[] value) {
        return new String(value, StandardCharsets.ISO_8859_1);
    }

    static String str(byte[] value, int offset, int length) {
        return new String(value, offset, length, StandardCharsets.ISO_8859_1);
    }

    static String ascii(byte[] value) {
        return new String(value, StandardCharsets.US_ASCII);
    }

    static Long toLong(String value) {
        if (value == null || value.isEmpty()) {
            return null;
        }
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    static Double toDouble(String value) {
        if (value == null || value.isEmpty()) {
            return null;
        }
        try {
            if ("inf".equalsIgnoreCase(value) || "+inf".equalsIgnoreCase(value)) {
                return Double.POSITIVE_INFINITY;
            }
            if ("-inf".equalsIgnoreCase(value)) {
                return Double.NEGATIVE_INFINITY;
            }
            double parsed = Double.parseDouble(value);
            return Double.isNaN(parsed) ? null : parsed;
        } catch (NumberFormatException e) {
            return null;
        }
    }

    static String formatDouble(double value) {
        if (Double.isNaN(value)) {
            return "nan";
        }
        if (Double.isInfinite(value)) {
            return value > 0 ? "inf" : "-inf";
        }
        if (value == Math.rint(value) && Math.abs(value) < 9.007199254740992E15) {
            return Long.toString((long) value);
        }
        String text = Double.toString(value);
        if (text.contains("E")) {
            text = text.replace("E", "e");
        }
        return text;
    }

    static String incrementDouble(String current, double increment) {
        double base = current == null ? 0.0 : Double.parseDouble(current);
        double result = base + increment;
        return formatDouble(result);
    }

    static String sha1Hex(byte[] data) {
        try {
            byte[] digest = java.security.MessageDigest.getInstance("SHA-1").digest(data);
            return hex(digest);
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    static String sha1Hex(String isoString) {
        return sha1Hex(bytes(isoString));
    }

    static String hex(byte[] data) {
        char[] chars = new char[data.length * 2];
        for (int i = 0; i < data.length; i++) {
            int v = data[i] & 0xFF;
            chars[i * 2] = HEX[v >>> 4];
            chars[i * 2 + 1] = HEX[v & 0x0F];
        }
        return new String(chars);
    }

    /**
     * Redis Cluster key hash slot (CRC16/XMODEM of the key or its hash tag).
     */
    static int slot(String key) {
        int start = key.indexOf('{');
        if (start >= 0) {
            int end = key.indexOf('}', start + 1);
            if (end > start + 1) {
                key = key.substring(start + 1, end);
            }
        }
        return crc16(bytes(key)) & 0x3FFF;
    }

    private static int crc16(byte[] bytes) {
        int crc = 0;
        for (byte b : bytes) {
            crc ^= (b & 0xFF) << 8;
            for (int i = 0; i < 8; i++) {
                if ((crc & 0x8000) != 0) {
                    crc = (crc << 1) ^ 0x1021;
                } else {
                    crc <<= 1;
                }
            }
        }
        return crc & 0xFFFF;
    }

    /**
     * Redis glob-style pattern matching ({@code *}, {@code ?}, {@code [...]}, backslash escape).
     */
    static boolean globMatch(String pattern, String value) {
        return globMatch(pattern, 0, value, 0);
    }

    private static boolean globMatch(String p, int pi, String s, int si) {
        while (pi < p.length()) {
            char pc = p.charAt(pi);
            if (pc == '*') {
                while (pi < p.length() && p.charAt(pi) == '*') {
                    pi++;
                }
                if (pi == p.length()) {
                    return true;
                }
                for (int i = si; i <= s.length(); i++) {
                    if (globMatch(p, pi, s, i)) {
                        return true;
                    }
                }
                return false;
            }
            if (si >= s.length()) {
                return false;
            }
            if (pc == '?') {
                pi++;
                si++;
            } else if (pc == '[') {
                pi++;
                boolean negate = pi < p.length() && p.charAt(pi) == '^';
                if (negate) {
                    pi++;
                }
                boolean matched = false;
                while (pi < p.length() && p.charAt(pi) != ']') {
                    char start = p.charAt(pi);
                    if (start == '\\' && pi + 1 < p.length()) {
                        start = p.charAt(++pi);
                    }
                    if (pi + 2 < p.length() && p.charAt(pi + 1) == '-' && p.charAt(pi + 2) != ']') {
                        char end = p.charAt(pi + 2);
                        if (end == '\\' && pi + 3 < p.length()) {
                            end = p.charAt(pi + 3);
                            pi++;
                        }
                        char c = s.charAt(si);
                        if (c >= start && c <= end) {
                            matched = true;
                        }
                        pi += 3;
                    } else {
                        if (s.charAt(si) == start) {
                            matched = true;
                        }
                        pi++;
                    }
                }
                if (pi < p.length()) {
                    pi++; // skip ']'
                }
                if (matched == negate) {
                    return false;
                }
                si++;
            } else {
                if (pc == '\\' && pi + 1 < p.length()) {
                    pc = p.charAt(++pi);
                }
                if (pc != s.charAt(si)) {
                    return false;
                }
                pi++;
                si++;
            }
        }
        return si == s.length();
    }
}