package io.mwone.plugins.zookeeper;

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
 * Serves the ZooKeeper client protocol on one or more ensemble ports over a shared {@link ZkStore}.
 */
final class ZookeeperServer {

    private final ZkStore store;
    private final long sweepIntervalMs;
    private final AtomicInteger connections = new AtomicInteger();
    private EventLoopGroup boss;
    private EventLoopGroup worker;
    private ScheduledExecutorService timer;
    private final List<Channel> listeners = new ArrayList<>();
    private final List<Integer> boundPorts = new ArrayList<>();

    ZookeeperServer(ZkStore store, long sweepIntervalMs) {
        this.store = store;
        this.sweepIntervalMs = Math.max(50, sweepIntervalMs);
    }

    ZkStore store() {
        return store;
    }

    void start(List<Integer> ports) throws InterruptedException {
        boss = new NioEventLoopGroup(1, daemonFactory("zk-mw-boss"));
        worker = new NioEventLoopGroup(2, daemonFactory("zk-mw-io"));
        timer = Executors.newSingleThreadScheduledExecutor(daemonFactory("zk-mw-timer"));
        timer.scheduleWithFixedDelay(this::expireSessions, sweepIntervalMs, sweepIntervalMs, TimeUnit.MILLISECONDS);
        for (int port : ports) {
            ServerBootstrap bootstrap = new ServerBootstrap();
            bootstrap.group(boss, worker)
                    .channel(NioServerSocketChannel.class)
                    .childOption(ChannelOption.TCP_NODELAY, true)
                    .childHandler(new ChannelInitializer<SocketChannel>() {
                        @Override
                        protected void initChannel(SocketChannel ch) {
                            ch.pipeline().addLast(new ZkFrameDecoder());
                            ch.pipeline().addLast(new ZkChannelHandler(ZookeeperServer.this));
                        }
                    });
            try {
                Channel channel = bootstrap.bind(new InetSocketAddress(port)).sync().channel();
                listeners.add(channel);
                boundPorts.add(port);
            } catch (Exception e) {
                stop();
                throw new IllegalStateException("Failed to bind ZooKeeper port " + port, e);
            }
        }
    }

    private void expireSessions() {
        try {
            store.expireSessions();
        } catch (RuntimeException ignored) {
            // Sweeper must never die from a malformed watch/session edge case.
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
        boundPorts.clear();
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

    void connectionOpened(ZkConnection connection) {
        connections.incrementAndGet();
    }

    void connectionClosed(ZkConnection connection) {
        connections.decrementAndGet();
    }

    void handleFourLetter(String command, ZkConnection connection) {
        String cmd = command.toLowerCase(java.util.Locale.ROOT);
        String response;
        switch (cmd) {
            case "ruok":
            case "isro":
                response = "imok\n";
                break;
            case "srvr":
                response = serverInfo();
                break;
            case "stat":
                response = serverInfo() + clientsInfo();
                break;
            case "mntr":
                response = metricsInfo();
                break;
            case "conf":
                response = configInfo();
                break;
            case "envi":
                response = environmentInfo();
                break;
            default:
                response = cmd + " is not executed because it is not in the whitelist.\n";
                break;
        }
        connection.writeTextAndClose(response);
    }

    private String serverInfo() {
        return "Zookeeper version: 3.8.8-mw-in-one, built on 01/01/2027 00:00 GMT\n"
                + "Latency min/avg/max: 0/0.0/0\n"
                + "Received: 0\n"
                + "Sent: 0\n"
                + "Connections: " + connections.get() + "\n"
                + "Outstanding: 0\n"
                + "Zxid: 0x" + Long.toHexString(store.currentZxid()) + "\n"
                + "Mode: standalone\n"
                + "Node count: " + store.nodeCount() + "\n";
    }

    private String clientsInfo() {
        return "Clients:\n"
                + "    /127.0.0.1:0[1](queued=0,recved=0,sent=0)\n"
                + "        lat=0, est=0, min=0, max=0, lout=0, lthr=0, q=0, r=0, s=0, st=0, to=0\n";
    }

    private String metricsInfo() {
        return "zk_version\t3.8.8-mw-in-one\n"
                + "zk_avg_latency\t0\n"
                + "zk_max_latency\t0\n"
                + "zk_min_latency\t0\n"
                + "zk_packets_received\t0\n"
                + "zk_packets_sent\t0\n"
                + "zk_num_alive_connections\t" + connections.get() + "\n"
                + "zk_outstanding_requests\t0\n"
                + "zk_server_state\tstandalone\n"
                + "zk_znode_count\t" + store.nodeCount() + "\n"
                + "zk_watch_count\t" + store.watchCount() + "\n"
                + "zk_ephemerals_count\t" + store.ephemeralCount() + "\n"
                + "zk_approximate_data_size\t0\n"
                + "zk_open_file_descriptor_count\t0\n"
                + "zk_max_file_descriptor_count\t0\n";
    }

    private String configInfo() {
        int port = boundPorts.isEmpty() ? 2181 : boundPorts.get(0);
        return "clientPort=" + port + "\n"
                + "dataDir=/mw-in-one/in-memory\n"
                + "dataLogDir=/mw-in-one/in-memory\n"
                + "tickTime=2000\n"
                + "maxClientCnxns=60\n"
                + "minSessionTimeout=1000\n"
                + "maxSessionTimeout=60000\n"
                + "initLimit=10\n"
                + "syncLimit=5\n";
    }

    private String environmentInfo() {
        return "Environment:\n"
                + "zookeeper.version=3.8.8-mw-in-one\n"
                + "host.name=localhost\n"
                + "java.version=" + System.getProperty("java.version", "unknown") + "\n"
                + "java.vendor=" + System.getProperty("java.vendor", "unknown") + "\n"
                + "os.name=" + System.getProperty("os.name", "unknown") + "\n"
                + "os.arch=" + System.getProperty("os.arch", "unknown") + "\n"
                + "user.dir=" + System.getProperty("user.dir", ".") + "\n";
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