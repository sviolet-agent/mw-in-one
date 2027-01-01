package io.mwone.plugins.rocketmq;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;
import java.util.List;

/**
 * Decodes RocketMQ Remoting frames: 4-byte total length followed by the payload
 * (4-byte header-length marker + JSON header + body).
 */
final class RemotingFrameDecoder extends ByteToMessageDecoder {

    private static final int MAX_FRAME = 32 * 1024 * 1024;

    @Override
    protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) {
        if (in.readableBytes() < 4) {
            return;
        }
        int total = in.getInt(in.readerIndex());
        if (total < 4 || total > MAX_FRAME) {
            ctx.close();
            return;
        }
        if (in.readableBytes() < 4 + total) {
            return;
        }
        in.skipBytes(4);
        byte[] payload = new byte[total];
        in.readBytes(payload);
        out.add(payload);
    }
}