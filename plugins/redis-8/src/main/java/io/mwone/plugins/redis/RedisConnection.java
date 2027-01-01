package io.mwone.plugins.redis;

import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Per-connection protocol state: RESP version, selected DB, MULTI/WATCH state, pub/sub
 * subscriptions and client metadata.
 */
final class RedisConnection {

    final RedisEngine engine;
    final RedisNode node;
    final Channel channel;
    final long id;
    volatile int protocol = 2;
    int db = 0;
    String name;
    String libName;
    String libVersion;
    boolean inMulti;
    boolean multiAborted;
    List<List<String>> multiQueue;
    final Map<String, Long> watched = new LinkedHashMap<>();
    long watchedFlush;
    int watchedDb;
    final Set<String> channels = new LinkedHashSet<>();
    final Set<String> patterns = new LinkedHashSet<>();
    boolean closeAfterReply;
    private volatile String host;

    RedisConnection(RedisEngine engine, RedisNode node, Channel channel, long id) {
        this.engine = engine;
        this.node = node;
        this.channel = channel;
        this.id = id;
    }

    String host() {
        String value = host;
        if (value == null) {
            value = engine.advertisedHost();
            if (value == null || value.isBlank()) {
                if (channel.localAddress() instanceof InetSocketAddress address && address.getAddress() != null) {
                    value = address.getAddress().getHostAddress();
                } else {
                    value = "127.0.0.1";
                }
            }
            host = value;
        }
        return value;
    }

    boolean subscribed() {
        return !channels.isEmpty() || !patterns.isEmpty();
    }

    int subscriptionCount() {
        return channels.size() + patterns.size();
    }

    void send(RespValue value) {
        if (value == null) {
            return;
        }
        if (channel.isActive()) {
            channel.writeAndFlush(Unpooled.wrappedBuffer(value.encode(protocol)));
        }
    }

    void resetState() {
        inMulti = false;
        multiAborted = false;
        multiQueue = null;
        watched.clear();
        watchedFlush = 0;
    }
}