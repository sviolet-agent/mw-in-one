package io.mwone.plugins.redis;

import java.util.ArrayList;
import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Redis plugin configuration ({@code sim.plugins.redis-8.*}).
 */
@ConfigurationProperties(prefix = "sim.plugins.redis-8")
public class RedisProperties {

    /**
     * Deployment shape: standalone | sentinel | cluster. Only the selected shape listens.
     */
    private String mode = "standalone";

    /** Port of the standalone node. */
    private int port = 6379;

    private Sentinel sentinel = new Sentinel();
    private Cluster cluster = new Cluster();

    public static class Sentinel {
        private int masterPort = 6379;
        private int replicaPort = 6380;
        private List<Integer> sentinelPorts = new ArrayList<>(List.of(26379, 26380, 26381));
        private String masterName = "mymaster";
        private int quorum = 2;

        public int getMasterPort() {
            return masterPort;
        }

        public void setMasterPort(int masterPort) {
            this.masterPort = masterPort;
        }

        public int getReplicaPort() {
            return replicaPort;
        }

        public void setReplicaPort(int replicaPort) {
            this.replicaPort = replicaPort;
        }

        public List<Integer> getSentinelPorts() {
            return sentinelPorts;
        }

        public void setSentinelPorts(List<Integer> sentinelPorts) {
            this.sentinelPorts = sentinelPorts == null ? new ArrayList<>() : new ArrayList<>(sentinelPorts);
        }

        public String getMasterName() {
            return masterName;
        }

        public void setMasterName(String masterName) {
            this.masterName = masterName;
        }

        public int getQuorum() {
            return quorum;
        }

        public void setQuorum(int quorum) {
            this.quorum = quorum;
        }
    }

    public static class Cluster {
        private List<Integer> ports = new ArrayList<>(List.of(7000, 7001, 7002));

        public List<Integer> getPorts() {
            return ports;
        }

        public void setPorts(List<Integer> ports) {
            this.ports = ports == null ? new ArrayList<>() : new ArrayList<>(ports);
        }
    }

    public String getMode() {
        return mode;
    }

    public void setMode(String mode) {
        this.mode = mode;
    }

    public int getPort() {
        return port;
    }

    public void setPort(int port) {
        this.port = port;
    }

    public Sentinel getSentinel() {
        return sentinel;
    }

    public void setSentinel(Sentinel sentinel) {
        this.sentinel = sentinel == null ? new Sentinel() : sentinel;
    }

    public Cluster getCluster() {
        return cluster;
    }

    public void setCluster(Cluster cluster) {
        this.cluster = cluster == null ? new Cluster() : cluster;
    }
}