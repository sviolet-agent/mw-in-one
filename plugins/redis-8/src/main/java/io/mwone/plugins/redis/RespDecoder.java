package io.mwone.plugins.redis;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * Decodes RESP client requests: arrays of bulk strings (the normal client format) and inline
 * commands ({@code PING\r\n}). Commands are emitted as lists of ISO-8859-1 encoded arguments.
 */
final class RespDecoder extends ByteToMessageDecoder {

    private static final int MAX_ARGS = 1024 * 1024;
    private static final int MAX_BULK = 512 * 1024 * 1024;

    private enum State { ARRAY, BULK_LENGTH, BULK_DATA }

    private State state = State.ARRAY;
    private int remaining;
    private int bulkLength;
    private List<String> args;

    @Override
    protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) {
        while (true) {
            if (state == State.ARRAY) {
                if (in.readableBytes() == 0) {
                    return;
                }
                byte first = in.getByte(in.readerIndex());
                if (first == '*') {
                    String line = readLine(in);
                    if (line == null) {
                        return;
                    }
                    int count;
                    try {
                        count = Integer.parseInt(line.substring(1).trim());
                    } catch (NumberFormatException e) {
                        throw new ProtocolException("invalid multibulk length");
                    }
                    if (count <= 0) {
                        continue;
                    }
                    if (count > MAX_ARGS) {
                        throw new ProtocolException("too many arguments");
                    }
                    remaining = count;
                    args = new ArrayList<>(Math.min(count, 16));
                    state = State.BULK_LENGTH;
                } else {
                    String line = readLine(in);
                    if (line == null) {
                        return;
                    }
                    String trimmed = line.trim();
                    if (!trimmed.isEmpty()) {
                        String[] parts = trimmed.split("\\s+");
                        out.add(List.of(parts));
                    }
                }
            } else if (state == State.BULK_LENGTH) {
                String line = readLine(in);
                if (line == null) {
                    return;
                }
                if (line.isEmpty() || line.charAt(0) != '$') {
                    throw new ProtocolException("expected bulk string length");
                }
                int length;
                try {
                    length = Integer.parseInt(line.substring(1).trim());
                } catch (NumberFormatException e) {
                    throw new ProtocolException("invalid bulk length");
                }
                if (length < 0 || length > MAX_BULK) {
                    throw new ProtocolException("invalid bulk length");
                }
                bulkLength = length;
                state = State.BULK_DATA;
            } else {
                if (in.readableBytes() < bulkLength + 2) {
                    return;
                }
                byte[] data = new byte[bulkLength];
                in.readBytes(data);
                in.skipBytes(2);
                args.add(new String(data, StandardCharsets.ISO_8859_1));
                remaining--;
                if (remaining == 0) {
                    out.add(args);
                    args = null;
                    state = State.ARRAY;
                } else {
                    state = State.BULK_LENGTH;
                }
            }
        }
    }

    private static String readLine(ByteBuf in) {
        int start = in.readerIndex();
        int readable = in.readableBytes();
        for (int i = 0; i < readable; i++) {
            if (in.getByte(start + i) == '\n') {
                int length = i;
                if (length > 0 && in.getByte(start + length - 1) == '\r') {
                    length--;
                }
                byte[] line = new byte[length];
                in.readBytes(line);
                // Consume the line terminator: LF, or CRLF if the byte before LF was CR.
                in.skipBytes(i + 1 - length);
                return new String(line, StandardCharsets.ISO_8859_1);
            }
        }
        if (in.readableBytes() > 256 * 1024) {
            throw new ProtocolException("line too long");
        }
        return null;
    }

    static final class ProtocolException extends RuntimeException {
        ProtocolException(String message) {
            super(message);
        }
    }
}
