package io.mwone.plugins.redis;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import java.util.ArrayList;
import java.util.List;

/**
 * Starts and stops the Netty listeners of one Redis plugin instance. All virtual nodes share
 * the boss/worker event loop groups owned by {@link RedisPlugin}.
 */
final class RedisNodeServer implements AutoCloseable {

    private final RedisNode node;
    private final Channel channel;

    private RedisNodeServer(RedisNode node, Channel channel) {
        this.node = node;
        this.channel = channel;
    }

    static List<RedisNodeServer> startAll(List<RedisNode> nodes, EventLoopGroup boss, EventLoopGroup worker) {
        List<RedisNodeServer> servers = new ArrayList<>();
        try {
            for (RedisNode node : nodes) {
                ServerBootstrap bootstrap = new ServerBootstrap();
                bootstrap.group(boss, worker)
                        .channel(NioServerSocketChannel.class)
                        .option(ChannelOption.SO_REUSEADDR, true)
                        .option(ChannelOption.SO_BACKLOG, 128)
                        .childOption(ChannelOption.TCP_NODELAY, true)
                        .childHandler(new ChannelInitializer<SocketChannel>() {
                            @Override
                            protected void initChannel(SocketChannel ch) {
                                ch.pipeline().addLast("resp-decoder", new RespDecoder());
                                ch.pipeline().addLast("redis-handler", new RedisChannelHandler(node.engine, node));
                            }
                        });
                Channel channel = bootstrap.bind(node.port).sync().channel();
                servers.add(new RedisNodeServer(node, channel));
            }
            return servers;
        } catch (Exception e) {
            for (RedisNodeServer server : servers) {
                server.close();
            }
            throw new IllegalStateException("Failed to bind Redis node port: " + e.getMessage(), e);
        }
    }

    int port() {
        return node.port;
    }

    @Override
    public void close() {
        try {
            if (channel != null) {
                channel.close().syncUninterruptibly();
            }
        } catch (RuntimeException ignored) {
            // best effort
        }
    }
}