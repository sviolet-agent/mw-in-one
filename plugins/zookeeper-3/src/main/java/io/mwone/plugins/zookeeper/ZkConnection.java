package io.mwone.plugins.zookeeper;

import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import java.nio.charset.StandardCharsets;

/**
 * One TCP client connection to a ZooKeeper simulator port. Safe to write from any thread because
 * Netty channel writes are thread-safe and preserve order per channel.
 */
final class ZkConnection {

    private final Channel channel;

    ZkConnection(Channel channel) {
        this.channel = channel;
    }

    boolean isOpen() {
        return channel.isActive();
    }

    void writeFrame(byte[] frame) {
        channel.writeAndFlush(Unpooled.wrappedBuffer(frame));
    }

    void sendWatchEvent(int type, int state, String path) {
        if (isOpen()) {
            writeFrame(ZkProtocol.watcherFrame(type, state, path));
        }
    }

    void sendExpiredAndClose() {
        if (channel.isActive()) {
            channel.writeAndFlush(Unpooled.wrappedBuffer(
                    ZkProtocol.watcherFrame(ZkProtocol.EVENT_NONE, ZkProtocol.STATE_EXPIRED, null)))
                    .addListener(ChannelFutureListener.CLOSE);
        }
    }

    void writeTextAndClose(String text) {
        if (channel.isActive()) {
            channel.writeAndFlush(Unpooled.copiedBuffer(text, StandardCharsets.UTF_8))
                    .addListener(ChannelFutureListener.CLOSE);
        }
    }

    void closeAfterFlush() {
        channel.writeAndFlush(Unpooled.EMPTY_BUFFER).addListener(ChannelFutureListener.CLOSE);
    }

    void close() {
        channel.close();
    }

    Channel channel() {
        return channel;
    }
}