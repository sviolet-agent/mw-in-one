package io.mwone.plugins.redis;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Redis Sentinel discovery commands and the restricted command set available on sentinel
 * nodes. The topology is static: one master, one replica and N sentinels, all in this process.
 */
final class SentinelCommands {

    private SentinelCommands() {
    }

    static RespValue handle(Cmd c) {
        String cmd = c.cmd();
        if ("SENTINEL".equals(cmd)) {
            return sentinel(c);
        }
        switch (cmd) {
            case "INFO":
                return RespValue.bulk(info(c));
            case "PING":
            case "ECHO":
            case "HELLO":
            case "AUTH":
            case "CLIENT":
            case "CONFIG":
            case "COMMAND":
            case "RESET":
            case "TIME":
            case "LASTSAVE":
                return ServerCommands.handle(c);
            case "SUBSCRIBE":
            case "UNSUBSCRIBE":
            case "PSUBSCRIBE":
            case "PUNSUBSCRIBE":
            case "PUBLISH":
            case "PUBSUB":
                return PubSubCommands.handle(c);
            case "ROLE":
                return RespValue.array(RespValue.bulk("sentinel"));
            default:
                return c.error("ERR unknown command '" + cmd.toLowerCase(Locale.ROOT) + "'");
        }
    }

    private static String info(Cmd c) {
        RedisProperties.Sentinel config = c.engine.properties.getSentinel();
        RedisNode master = c.engine.masterNode();
        RedisNode replica = c.engine.replicaNode();
        long uptime = Math.max(0, (System.currentTimeMillis() - c.engine.startedAt) / 1000);
        String host = c.conn.host();
        String masterAddress = host + ":" + (master == null ? config.getMasterPort() : master.port);
        int sentinels = c.engine.sentinelNodes().size();
        return "# Server\r\n"
                + "redis_version:8.6.10\r\n"
                + "redis_git_sha1:0\r\n"
                + "redis_git_dirty:0\r\n"
                + "redis_build_id:mw-in-one\r\n"
                + "redis_mode:sentinel\r\n"
                + "os:mw-in-one (JVM)\r\n"
                + "arch_bits:64\r\n"
                + "process_id:" + ProcessHandle.current().pid() + "\r\n"
                + "run_id:" + c.node.runId + "\r\n"
                + "tcp_port:" + c.node.port + "\r\n"
                + "uptime_in_seconds:" + uptime + "\r\n"
                + "uptime_in_days:0\r\n"
                + "hz:10\r\n"
                + "configured_hz:10\r\n"
                + "executable:mw-in-one\r\n"
                + "# Sentinel\r\n"
                + "sentinel_masters:1\r\n"
                + "sentinel_tilt:0\r\n"
                + "sentinel_running_scripts:0\r\n"
                + "sentinel_scripts_queue_length:0\r\n"
                + "sentinel_simulate_failure_flags:0\r\n"
                + "master0:name=" + config.getMasterName() + ",status=ok,address=" + masterAddress
                + ",slaves=" + (replica == null ? 0 : 1) + ",sentinels=" + sentinels + "\r\n";
    }

    private static RespValue sentinel(Cmd c) {
        if (c.size() < 2) {
            return c.wrongArity();
        }
        String sub = c.arg(1).toUpperCase(Locale.ROOT);
        RedisProperties.Sentinel config = c.engine.properties.getSentinel();
        String masterName = config.getMasterName();
        RedisNode master = c.engine.masterNode();
        RedisNode replica = c.engine.replicaNode();
        String host = c.conn.host();
        switch (sub) {
            case "MASTERS": {
                if (master == null) {
                    return RespValue.array();
                }
                return RespValue.array(mapReply(masterFields(c, config, master, replica, host)));
            }
            case "MASTER": {
                if (c.size() != 3) {
                    return c.wrongArity();
                }
                if (!masterName.equals(c.arg(2)) || master == null) {
                    return RespValue.nullArray();
                }
                return mapReply(masterFields(c, config, master, replica, host));
            }
            case "REPLICAS":
            case "SLAVES": {
                if (c.size() != 3) {
                    return c.wrongArity();
                }
                if (!masterName.equals(c.arg(2)) || replica == null || master == null) {
                    return RespValue.array();
                }
                return RespValue.array(mapReply(replicaFields(c, master, replica, host)));
            }
            case "SENTINELS": {
                if (c.size() != 3) {
                    return c.wrongArity();
                }
                if (!masterName.equals(c.arg(2))) {
                    return RespValue.array();
                }
                List<RespValue> result = new ArrayList<>();
                for (RedisNode sentinel : c.engine.sentinelNodes()) {
                    if (sentinel == c.node) {
                        continue;
                    }
                    result.add(mapReply(sentinelFields(c, sentinel, host)));
                }
                return RespValue.array(result);
            }
            case "GET-MASTER-ADDR-BY-NAME": {
                if (c.size() != 3) {
                    return c.wrongArity();
                }
                if (!masterName.equals(c.arg(2)) || master == null) {
                    return RespValue.nullArray();
                }
                return RespValue.array(RespValue.bulk(host), RespValue.bulk(String.valueOf(master.port)));
            }
            case "CKQUORUM": {
                if (c.size() != 3) {
                    return c.wrongArity();
                }
                if (!masterName.equals(c.arg(2))) {
                    return c.error("ERR No such master with that name");
                }
                int usable = c.engine.sentinelNodes().size();
                int quorum = config.getQuorum();
                if (usable >= quorum) {
                    return RespValue.simple("OK " + usable + " usable Sentinels. Quorum and failover authorization can be reached");
                }
                return RespValue.simple("NOQUORUM " + usable + " usable Sentinels. Not enough to reach quorum.");
            }
            case "IS-MASTER-DOWN-BY-ADDR":
                return RespValue.array(RespValue.integer(0), RespValue.bulk("-"));
            case "MYID":
                return RespValue.bulk(c.node.runId);
            case "FAILOVER":
                if (c.size() >= 3 && !masterName.equals(c.arg(2))) {
                    return c.error("ERR No such master with that name");
                }
                return c.error("ERR failover is not supported by mw-in-one (the master is always available)");
            case "RESET":
                return RespValue.integer(0);
            case "FLUSHCONFIG":
                return c.ok();
            case "HELP":
                return RespValue.strings(List.of("SENTINEL MASTER <master-name>", "SENTINEL MASTERS",
                        "SENTINEL REPLICAS <master-name>", "SENTINEL SENTINELS <master-name>",
                        "SENTINEL GET-MASTER-ADDR-BY-NAME <master-name>", "SENTINEL CKQUORUM <master-name>",
                        "SENTINEL MYID"));
            default:
                return c.error("ERR Unknown sentinel subcommand '" + sub.toLowerCase(Locale.ROOT) + "'");
        }
    }

    private static Map<String, String> masterFields(Cmd c, RedisProperties.Sentinel config, RedisNode master,
            RedisNode replica, String host) {
        Map<String, String> fields = new LinkedHashMap<>();
        fields.put("name", config.getMasterName());
        fields.put("ip", host);
        fields.put("port", String.valueOf(master.port));
        fields.put("runid", master.runId);
        fields.put("flags", "master");
        fields.put("link-pending-commands", "0");
        fields.put("link-refcount", "1");
        fields.put("last-ping-sent", "0");
        fields.put("last-ok-ping-reply", "150");
        fields.put("last-ping-reply", "150");
        fields.put("down-after-milliseconds", "30000");
        fields.put("info-refresh", "10000");
        fields.put("role-reported", "master");
        fields.put("role-reported-time", "0");
        fields.put("config-epoch", "1");
        fields.put("num-slaves", replica == null ? "0" : "1");
        fields.put("num-other-sentinels", String.valueOf(Math.max(0, c.engine.sentinelNodes().size() - 1)));
        fields.put("quorum", String.valueOf(config.getQuorum()));
        fields.put("failover-timeout", "180000");
        fields.put("parallel-syncs", "1");
        return fields;
    }

    private static Map<String, String> replicaFields(Cmd c, RedisNode master, RedisNode replica, String host) {
        Map<String, String> fields = new LinkedHashMap<>();
        fields.put("name", host + ":" + replica.port);
        fields.put("ip", host);
        fields.put("port", String.valueOf(replica.port));
        fields.put("runid", replica.runId);
        fields.put("flags", "slave");
        fields.put("link-pending-commands", "0");
        fields.put("link-refcount", "1");
        fields.put("last-ping-sent", "0");
        fields.put("last-ok-ping-reply", "150");
        fields.put("last-ping-reply", "150");
        fields.put("down-after-milliseconds", "30000");
        fields.put("info-refresh", "10000");
        fields.put("role-reported", "slave");
        fields.put("role-reported-time", "0");
        fields.put("master-link-down-time", "0");
        fields.put("master-link-status", "ok");
        fields.put("master-host", host);
        fields.put("master-port", String.valueOf(master.port));
        fields.put("slave-repl-offset", "0");
        fields.put("replica-announced", "1");
        fields.put("slave-priority", "100");
        fields.put("config-epoch", "1");
        return fields;
    }

    private static Map<String, String> sentinelFields(Cmd c, RedisNode sentinel, String host) {
        Map<String, String> fields = new LinkedHashMap<>();
        fields.put("name", sentinel.runId);
        fields.put("ip", host);
        fields.put("port", String.valueOf(sentinel.port));
        fields.put("runid", sentinel.runId);
        fields.put("flags", "sentinel");
        fields.put("link-pending-commands", "0");
        fields.put("link-refcount", "1");
        fields.put("last-ping-sent", "0");
        fields.put("last-ok-ping-reply", "150");
        fields.put("last-ping-reply", "150");
        fields.put("down-after-milliseconds", "30000");
        fields.put("last-hello-message", "0");
        fields.put("voted-leader", "?");
        fields.put("voted-leader-epoch", "0");
        return fields;
    }

    private static RespValue mapReply(Map<String, String> fields) {
        Map<String, RespValue> map = new LinkedHashMap<>();
        for (Map.Entry<String, String> entry : fields.entrySet()) {
            map.put(entry.getKey(), RespValue.bulk(entry.getValue()));
        }
        return RespValue.map(map);
    }
}