package io.mwone.plugins.zookeeper;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;
import java.util.List;

/**
 * Decodes the ZooKeeper Jute framing (4-byte big-endian length prefix) and the raw four-letter
 * health commands. A four-letter command is only recognized on the very first bytes of a
 * connection (normal frames start with a small length value whose first bytes are 0x00).
 */
final class ZkFrameDecoder extends ByteToMessageDecoder {

    private static final int MAX_FRAME = 4 * 1024 * 1024;

    @Override
    protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) {
        while (true) {
            if (in.readableBytes() < 4) {
                return;
            }
            byte[] prefix = new byte[4];
            in.getBytes(in.readerIndex(), prefix);
            String maybeFour = fourLetter(prefix);
            if (maybeFour != null) {
                int skip = Math.min(in.readableBytes(), 32);
                in.skipBytes(skip);
                out.add(new Frame(null, maybeFour));
                return;
            }
            int len = in.getInt(in.readerIndex());
            if (len < 0 || len > MAX_FRAME) {
                ctx.close();
                return;
            }
            if (in.readableBytes() < 4 + len) {
                return;
            }
            in.skipBytes(4);
            byte[] payload = new byte[len];
            in.readBytes(payload);
            out.add(new Frame(payload, null));
            if (in.readableBytes() == 0) {
                return;
            }
        }
    }

    private static String fourLetter(byte[] p) {
        for (byte b : p) {
            if (b < 'a' || b > 'z') {
                return null;
            }
        }
        return new String(p, java.nio.charset.StandardCharsets.US_ASCII);
    }

    record Frame(byte[] payload, String fourLetter) {
    }
}