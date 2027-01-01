package io.mwone.plugins.redis;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * CLUSTER discovery commands for the cluster mode (address-level simulation: every node shares
 * the same dataset, so CLUSTER SLOTS/SHARDS/NODES advertise all ports of this process).
 */
final class ClusterCommands {

    private ClusterCommands() {
    }

    static RespValue handle(Cmd c) {
        if (!"CLUSTER".equals(c.cmd())) {
            return null;
        }
        if (c.size() < 2) {
            return c.wrongArity();
        }
        if (c.engine.mode != RedisMode.CLUSTER) {
            return c.error("ERR This instance has cluster support disabled");
        }
        String sub = c.arg(1).toUpperCase(Locale.ROOT);
        switch (sub) {
            case "INFO":
                return RespValue.bulk(info(c));
            case "MYID":
                return RespValue.bulk(c.node.nodeId);
            case "NODES":
                return RespValue.bulk(nodes(c));
            case "SLOTS":
                return slots(c);
            case "SHARDS":
                return shards(c);
            case "KEYSLOT":
                if (c.size() != 3) {
                    return c.wrongArity();
                }
                return RespValue.integer(RedisKeyUtil.slot(c.arg(2)));
            case "COUNTKEYSINSLOT": {
                if (c.size() != 3) {
                    return c.wrongArity();
                }
                Integer slot = c.intArg(2);
                if (slot == null || slot < 0 || slot > 16383) {
                    return c.error("ERR Invalid slot");
                }
                long count = 0;
                for (String key : c.engine.store.keys(0)) {
                    if (RedisKeyUtil.slot(key) == slot) {
                        count++;
                    }
                }
                return RespValue.integer(count);
            }
            case "GETKEYSINSLOT": {
                if (c.size() != 4) {
                    return c.wrongArity();
                }
                Integer slot = c.intArg(2);
                Integer count = c.intArg(3);
                if (slot == null || slot < 0 || slot > 16383) {
                    return c.error("ERR Invalid slot");
                }
                if (count == null || count < 0) {
                    return c.notInteger();
                }
                List<RespValue> result = new ArrayList<>();
                for (String key : c.engine.store.keys(0)) {
                    if (result.size() >= count) {
                        break;
                    }
                    if (RedisKeyUtil.slot(key) == slot) {
                        result.add(RespValue.bulk(key));
                    }
                }
                return RespValue.array(result);
            }
            case "MEET":
                return c.ok();
            case "ADDSLOTS":
            case "ADDSLOTSRANGE":
            case "DELSLOTS":
            case "DELSLOTSRANGE":
            case "SETSLOT":
            case "BUMPEPOCH":
            case "FORGET":
            case "RESET":
            case "FAILOVER":
            case "REPLICATE":
            case "REPLICAS":
            case "LINKS":
            case "FLUSHSLOTS":
                return c.error("ERR CLUSTER " + sub + " is not supported by mw-in-one (fixed topology)");
            case "HELP":
                return RespValue.strings(List.of("CLUSTER INFO", "CLUSTER MYID", "CLUSTER NODES",
                        "CLUSTER SLOTS", "CLUSTER SHARDS", "CLUSTER KEYSLOT <key>",
                        "CLUSTER COUNTKEYSINSLOT <slot>", "CLUSTER GETKEYSINSLOT <slot> <count>"));
            default:
                return c.error("ERR unknown subcommand '" + sub.toLowerCase(Locale.ROOT) + "'. Try CLUSTER HELP.");
        }
    }

    private static String info(Cmd c) {
        int count = c.engine.nodes().size();
        return "cluster_state:ok\r\n"
                + "cluster_slots_assigned:16384\r\n"
                + "cluster_slots_ok:16384\r\n"
                + "cluster_slots_pfail:0\r\n"
                + "cluster_slots_fail:0\r\n"
                + "cluster_known_nodes:" + count + "\r\n"
                + "cluster_size:" + count + "\r\n"
                + "cluster_current_epoch:1\r\n"
                + "cluster_my_epoch:1\r\n"
                + "cluster_stats_messages_sent:0\r\n"
                + "cluster_stats_messages_received:0\r\n"
                + "total_cluster_links_buffer_limit_exceeded:0";
    }

    private static String nodes(Cmd c) {
        StringBuilder sb = new StringBuilder();
        for (RedisNode node : c.engine.nodes()) {
            if (sb.length() > 0) {
                sb.append('\n');
            }
            sb.append(node.nodeId).append(' ')
                    .append(c.conn.host()).append(':').append(node.port).append('@').append(node.port + 10000)
                    .append(' ')
                    .append(node == c.node ? "myself,master" : "master")
                    .append(" - 0 0 1 connected");
            for (String range : node.slotRanges()) {
                sb.append(' ').append(range);
            }
        }
        return sb.toString();
    }

    private static RespValue slots(Cmd c) {
        List<RespValue> shards = new ArrayList<>();
        for (RedisNode node : c.engine.nodes()) {
            if (node.slotStart < 0) {
                continue;
            }
            shards.add(RespValue.array(
                    RespValue.integer(node.slotStart),
                    RespValue.integer(node.slotEnd),
                    RespValue.array(RespValue.bulk(c.conn.host()), RespValue.integer(node.port),
                            RespValue.bulk(node.nodeId))));
        }
        return RespValue.array(shards);
    }

    private static RespValue shards(Cmd c) {
        List<RespValue> shards = new ArrayList<>();
        for (RedisNode node : c.engine.nodes()) {
            if (node.slotStart < 0) {
                continue;
            }
            Map<String, RespValue> nodeMap = new LinkedHashMap<>();
            nodeMap.put("id", RespValue.bulk(node.nodeId));
            nodeMap.put("port", RespValue.integer(node.port));
            nodeMap.put("ip", RespValue.bulk(c.conn.host()));
            nodeMap.put("endpoint", RespValue.bulk(c.conn.host()));
            nodeMap.put("role", RespValue.bulk(node.isMaster() ? "master" : "replica"));
            nodeMap.put("replication-offset", RespValue.integer(0));
            nodeMap.put("health", RespValue.bulk("online"));

            Map<String, RespValue> shardMap = new LinkedHashMap<>();
            shardMap.put("slots", RespValue.array(RespValue.array(RespValue.integer(node.slotStart), RespValue.integer(node.slotEnd))));
            shardMap.put("nodes", RespValue.array(RespValue.map(nodeMap)));
            shards.add(RespValue.map(shardMap));
        }
        return RespValue.array(shards);
    }
}