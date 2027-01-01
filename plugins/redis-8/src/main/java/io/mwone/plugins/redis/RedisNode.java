package io.mwone.plugins.redis;

import java.util.ArrayList;
import java.util.List;

/**
 * One virtual Redis node (standalone, master, replica, sentinel or cluster node) sharing a
 * single engine. Slots are assigned evenly when the mode is cluster.
 */
final class RedisNode {

    final RedisEngine engine;
    final String key;
    final String role;
    final int port;
    final String runId;
    final String nodeId;
    final int slotStart;
    final int slotEnd;
    final boolean sentinel;

    RedisNode(RedisEngine engine, String key, String role, int port, boolean sentinel, int slotStart, int slotEnd) {
        this.engine = engine;
        this.key = key;
        this.role = role;
        this.port = port;
        this.sentinel = sentinel;
        this.slotStart = slotStart;
        this.slotEnd = slotEnd;
        this.nodeId = RedisKeyUtil.sha1Hex("mw-in-one-redis-8:" + role + ":" + port + ":" + key).substring(0, 40);
        this.runId = RedisKeyUtil.sha1Hex("mw-in-one-run:" + role + ":" + port + ":" + key).substring(0, 40);
    }

    boolean isMaster() {
        return "standalone".equals(role) || "master".equals(role) || "cluster-node".equals(role);
    }

    boolean ownedByCluster(int slot) {
        return slotStart >= 0 && slot >= slotStart && slot <= slotEnd;
    }

    List<String> slotRanges() {
        List<String> ranges = new ArrayList<>();
        if (slotStart >= 0) {
            ranges.add(slotStart == slotEnd ? String.valueOf(slotStart) : slotStart + "-" + slotEnd);
        }
        return ranges;
    }

    RedisNode ownerOf(int slot) {
        for (RedisNode node : engine.nodes()) {
            if (node.ownedByCluster(slot)) {
                return node;
            }
        }
        return this;
    }
}