package io.mwone.plugins.rocketmq;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Serves the RocketMQ Remoting protocol on a NameServer port and a Broker port.
 */
final class RocketmqServer {

    private final RocketmqProperties properties;
    private final String advertisedHost;
    private final List<Channel> listeners = new ArrayList<>();
    private RocketmqBroker broker;
    private RocketmqNamesrv namesrv;
    private EventLoopGroup boss;
    private EventLoopGroup worker;
    private ScheduledExecutorService timer;

    RocketmqServer(RocketmqProperties properties, String advertisedHost) {
        this.properties = properties;
        this.advertisedHost = advertisedHost;
    }

    void start(int namesrvPort, int brokerPort) {
        boss = new NioEventLoopGroup(1, daemonFactory("rmq-mw-boss"));
        worker = new NioEventLoopGroup(2, daemonFactory("rmq-mw-io"));
        timer = Executors.newSingleThreadScheduledExecutor(daemonFactory("rmq-mw-timer"));
        broker = new RocketmqBroker(properties, timer);
        namesrv = new RocketmqNamesrv(properties, advertisedHost);
        try {
            bind(namesrvPort, "NameServer", (connection, request) -> namesrv.handle(request, connection));
            bind(brokerPort, "Broker", (connection, request) -> {
                InetSocketAddress remote = connection.channel().remoteAddress() instanceof InetSocketAddress addr
                        ? addr : null;
                return broker.handle(connection, request, remote);
            });
        } catch (RuntimeException e) {
            stop();
            throw e;
        }
    }

    private void bind(int port, String roleName, Handler handler) {
        ServerBootstrap bootstrap = new ServerBootstrap();
        bootstrap.group(boss, worker)
                .channel(NioServerSocketChannel.class)
                .childOption(ChannelOption.TCP_NODELAY, true)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ch.pipeline().addLast(new RemotingFrameDecoder());
                        ch.pipeline().addLast(new RocketmqChannelHandler(handler));
                    }
                });
        try {
            Channel channel = bootstrap.bind(new InetSocketAddress(port)).sync().channel();
            listeners.add(channel);
        } catch (Exception e) {
            throw new IllegalStateException("Failed to bind RocketMQ " + roleName + " port " + port, e);
        }
    }

    void stop() {
        for (Channel listener : listeners) {
            try {
                listener.close().syncUninterruptibly();
            } catch (RuntimeException ignored) {
            }
        }
        listeners.clear();
        if (timer != null) {
            timer.shutdownNow();
        }
        if (boss != null) {
            boss.shutdownGracefully(0, 1, TimeUnit.SECONDS).syncUninterruptibly();
        }
        if (worker != null) {
            worker.shutdownGracefully(0, 1, TimeUnit.SECONDS).syncUninterruptibly();
        }
    }

    RocketmqBroker broker() {
        return broker;
    }

    @FunctionalInterface
    interface Handler {
        RemotingCodec.Response handle(RemotingConnection connection, RemotingCodec.Request request);
    }

    private static final class RocketmqChannelHandler
            extends io.netty.channel.SimpleChannelInboundHandler<byte[]> {

        private final Handler handler;
        private RemotingConnection connection;

        private RocketmqChannelHandler(Handler handler) {
            this.handler = handler;
        }

        @Override
        public void channelActive(io.netty.channel.ChannelHandlerContext ctx) {
            connection = new RemotingConnection(ctx.channel());
        }

        @Override
        protected void channelRead0(io.netty.channel.ChannelHandlerContext ctx, byte[] frame) {
            RemotingCodec.Request request;
            try {
                request = RemotingCodec.parseRequest(frame);
            } catch (RuntimeException e) {
                ctx.close();
                return;
            }
            RemotingCodec.Response response;
            try {
                response = handler.handle(connection, request);
            } catch (RuntimeException e) {
                response = RemotingCodec.Response.error(RemotingCodec.RESPONSE_SYSTEM_ERROR,
                        "mw-in-one broker failed to process request: " + e.getMessage());
            }
            if (response != null && !request.oneway()) {
                connection.sendResponse(request.opaque(), request.version(), response);
            }
        }

        @Override
        public void exceptionCaught(io.netty.channel.ChannelHandlerContext ctx, Throwable cause) {
            ctx.close();
        }
    }

    private static ThreadFactory daemonFactory(String prefix) {
        AtomicInteger seq = new AtomicInteger();
        return runnable -> {
            Thread thread = new Thread(runnable, prefix + "-" + seq.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        };
    }
}
