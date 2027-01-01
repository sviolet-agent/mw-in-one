package io.mwone.plugins.rocketmq;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Configuration for the RocketMQ Remoting simulator ({@code sim.plugins.rocketmq-remoting.*}).
 */
@ConfigurationProperties(prefix = "sim.plugins.rocketmq-remoting")
public class RocketmqProperties {

    private boolean enabled = true;

    /** NameServer port (client route lookup). */
    private int namesrvPort = 9876;

    /** Broker port (send, pull, heartbeat, offsets). */
    private int brokerPort = 10911;

    private String brokerName = "broker-a";

    private String cluster = "DefaultCluster";

    /** Read/write queue count per topic. */
    private int queueNums = 4;

    /** Hard cap on stored messages per queue to bound memory; sends fail with SYSTEM_BUSY beyond it. */
    private int maxMessagesPerQueue = 10000;

    /** Long-poll timeout cap for pull requests (milliseconds). */
    private long maxPullHoldMs = 30000;

    /** Consumers without a heartbeat for this long are removed (seconds). */
    private int consumerTimeoutSeconds = 120;

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public int getNamesrvPort() {
        return namesrvPort;
    }

    public void setNamesrvPort(int namesrvPort) {
        this.namesrvPort = namesrvPort;
    }

    public int getBrokerPort() {
        return brokerPort;
    }

    public void setBrokerPort(int brokerPort) {
        this.brokerPort = brokerPort;
    }

    public String getBrokerName() {
        return brokerName;
    }

    public void setBrokerName(String brokerName) {
        this.brokerName = brokerName;
    }

    public String getCluster() {
        return cluster;
    }

    public void setCluster(String cluster) {
        this.cluster = cluster;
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

    public long getMaxPullHoldMs() {
        return maxPullHoldMs;
    }

    public void setMaxPullHoldMs(long maxPullHoldMs) {
        this.maxPullHoldMs = maxPullHoldMs;
    }

    public int getConsumerTimeoutSeconds() {
        return consumerTimeoutSeconds;
    }

    public void setConsumerTimeoutSeconds(int consumerTimeoutSeconds) {
        this.consumerTimeoutSeconds = consumerTimeoutSeconds;
    }
}