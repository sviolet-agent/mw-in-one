package io.mwone.plugins.rocketmq.grpc;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Configuration for the RocketMQ gRPC (Proxy v2) simulator
 * ({@code sim.plugins.rocketmq-grpc.*}).
 */
@ConfigurationProperties(prefix = "sim.plugins.rocketmq-grpc")
public class RocketmqGrpcProperties {

    private boolean enabled = true;

    /** gRPC Proxy port (client endpoints {@code host:port}). */
    private int port = 8082;

    private String brokerName = "broker-a";

    /** Read/write queue count per auto-created topic. */
    private int queueNums = 4;

    /** Hard cap on stored messages per queue; sends fail with TOO_MANY_REQUESTS beyond it. */
    private int maxMessagesPerQueue = 10000;

    /** Default long-polling timeout sent to Push Consumers and used by ReceiveMessage (ms). */
    private long longPollTimeoutMs = 15000;

    /** Receive batch size advertised to Push Consumers. */
    private int receiveBatchSize = 32;

    /** Invisible duration used for Push Consumer deliveries (auto_renew=true), in ms. */
    private long invisibleDurationMs = 60000;

    /** Max message body size advertised to producers and enforced on SendMessage (bytes). */
    private int maxMessageSize = 4 * 1024 * 1024;

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public int getPort() {
        return port;
    }

    public void setPort(int port) {
        this.port = port;
    }

    public String getBrokerName() {
        return brokerName;
    }

    public void setBrokerName(String brokerName) {
        this.brokerName = brokerName;
    }

    public int getQueueNums() {
        return queueNums;
    }

    public void setQueueNums(int queueNums) {
        this.queueNums = queueNums;
    }

    public int getMaxMessagesPerQueue() {
        return maxMessagesPerQueue;
    }

    public void setMaxMessagesPerQueue(int maxMessagesPerQueue) {
        this.maxMessagesPerQueue = maxMessagesPerQueue;
    }

    public long getLongPollTimeoutMs() {
        return longPollTimeoutMs;
    }

    public void setLongPollTimeoutMs(long longPollTimeoutMs) {
        this.longPollTimeoutMs = longPollTimeoutMs;
    }

    public int getReceiveBatchSize() {
        return receiveBatchSize;
    }

    public void setReceiveBatchSize(int receiveBatchSize) {
        this.receiveBatchSize = receiveBatchSize;
    }

    public long getInvisibleDurationMs() {
        return invisibleDurationMs;
    }

    public void setInvisibleDurationMs(long invisibleDurationMs) {
        this.invisibleDurationMs = invisibleDurationMs;
    }

    public int getMaxMessageSize() {
        return maxMessageSize;
    }

    public void setMaxMessageSize(int maxMessageSize) {
        this.maxMessageSize = maxMessageSize;
    }
}