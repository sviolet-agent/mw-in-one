package io.mwone.plugins.rocketmq;

import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;

/**
 * One TCP connection to either the NameServer or Broker port. Netty channel writes are
 * thread-safe, so held pull responses and timeouts can be written from the timer thread.
 */
final class RemotingConnection {

    private final Channel channel;

    RemotingConnection(Channel channel) {
        this.channel = channel;
    }

    Channel channel() {
        return channel;
    }

    boolean isActive() {
        return channel.isActive();
    }

    void sendResponse(int opaque, int version, RemotingCodec.Response response) {
        if (!channel.isActive()) {
            return;
        }
        byte[] frame = RemotingCodec.encodeResponse(opaque, version, response);
        channel.writeAndFlush(Unpooled.wrappedBuffer(frame));
    }

    void close() {
        channel.close();
    }
}