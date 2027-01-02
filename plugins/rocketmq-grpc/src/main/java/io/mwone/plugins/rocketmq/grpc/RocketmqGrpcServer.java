package io.mwone.plugins.rocketmq.grpc;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Owns the embedded gRPC server (netty-shaded transport) for the RocketMQ proxy simulator.
 */
final class RocketmqGrpcServer {

    private final RocketmqGrpcBroker broker;
    private final RocketmqGrpcProperties properties;
    private final String advertisedHost;
    private final int port;
    private Server server;
    private ExecutorService executor;

    RocketmqGrpcServer(RocketmqGrpcBroker broker, RocketmqGrpcProperties properties,
            String advertisedHost, int port) {
        this.broker = broker;
        this.properties = properties;
        this.advertisedHost = advertisedHost;
        this.port = port;
    }

    void start() {
        try {
            executor = Executors.newCachedThreadPool(daemonFactory("rmq-grpc-mw"));
            RocketmqGrpcService service = new RocketmqGrpcService(broker, properties, advertisedHost, port);
            server = ServerBuilder.forPort(port)
                    .executor(executor)
                    .addService(service)
                    .build()
                    .start();
        } catch (Exception e) {
            stop();
            throw new IllegalStateException("Failed to bind RocketMQ gRPC port " + port, e);
        }
    }

    void stop() {
        Server current = this.server;
        this.server = null;
        if (current != null) {
            current.shutdownNow();
            try {
                current.awaitTermination(2, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        if (executor != null) {
            executor.shutdownNow();
            executor = null;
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