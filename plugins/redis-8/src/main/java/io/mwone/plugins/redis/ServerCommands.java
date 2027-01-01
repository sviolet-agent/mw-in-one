package io.mwone.plugins.redis;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Connection, server-info and administration commands.
 */
final class ServerCommands {

    private static final String VERSION = "8.6.10";

    private static final Map<String, String> CONFIG_VALUES = new LinkedHashMap<>();

    static {
        CONFIG_VALUES.put("maxmemory", "0");
        CONFIG_VALUES.put("maxmemory-policy", "noeviction");
        CONFIG_VALUES.put("appendonly", "no");
        CONFIG_VALUES.put("save", "");
        CONFIG_VALUES.put("notify-keyspace-events", "");
        CONFIG_VALUES.put("databases", "16");
        CONFIG_VALUES.put("timeout", "0");
        CONFIG_VALUES.put("tcp-keepalive", "300");
        CONFIG_VALUES.put("proto-max-bulk-len", "536870912");
        CONFIG_VALUES.put("cluster-require-full-coverage", "no");
        CONFIG_VALUES.put("replica-read-only", "yes");
        CONFIG_VALUES.put("slave-read-only", "yes");
        CONFIG_VALUES.put("masterauth", "");
        CONFIG_VALUES.put("requirepass", "");
        CONFIG_VALUES.put("lazyfree-lazy-expire", "no");
        CONFIG_VALUES.put("list-max-listpack-size", "-2");
        CONFIG_VALUES.put("hash-max-listpack-entries", "512");
        CONFIG_VALUES.put("set-max-intset-entries", "512");
        CONFIG_VALUES.put("zset-max-listpack-entries", "128");
        CONFIG_VALUES.put("hz", "10");
        CONFIG_VALUES.put("protected-mode", "no");
        CONFIG_VALUES.put("dir", "");
        CONFIG_VALUES.put("dbfilename", "");
        CONFIG_VALUES.put("rdbcompression", "yes");
        CONFIG_VALUES.put("aof-use-rdb-preamble", "yes");
        CONFIG_VALUES.put("repl-diskless-sync", "yes");
        CONFIG_VALUES.put("latency-tracking", "yes");
        CONFIG_VALUES.put("enable-protected-configs", "no");
        CONFIG_VALUES.put("enable-debug-command", "no");
        CONFIG_VALUES.put("enable-module-command", "no");
    }

    private ServerCommands() {
    }

    static RespValue handle(Cmd c) {
        switch (c.cmd()) {
            case "PING":
                return ping(c);
            case "ECHO":
                return c.size() == 2 ? RespValue.bulk(c.arg(1)) : c.wrongArity();
            case "HELLO":
                return hello(c);
            case "AUTH":
                return c.error("ERR AUTH <password> called without any password configured for the default user. "
                        + "Are you sure your configuration is correct?");
            case "SELECT":
                return select(c);
            case "CLIENT":
                return client(c);
            case "RESET":
                return reset(c);
            case "COMMAND":
                return command(c);
            case "INFO":
                return info(c);
            case "CONFIG":
                return config(c);
            case "ROLE":
                return role(c);
            case "TIME": {
                long now = System.currentTimeMillis();
                return RespValue.array(RespValue.bulk(String.valueOf(now / 1000)),
                        RespValue.bulk(String.valueOf((now % 1000) * 1000)));
            }
            case "LASTSAVE":
                return RespValue.integer(c.engine.startedAt / 1000);
            case "DBSIZE":
                return RespValue.integer(ownedKeys(c).size());
            case "FLUSHDB":
                return flushDb(c);
            case "FLUSHALL":
                c.engine.store.flushAll();
                return c.ok();
            case "READONLY":
            case "READWRITE":
                return c.engine.mode == RedisMode.CLUSTER ? c.ok()
                        : c.error("ERR This instance has cluster support disabled");
            case "MODULE":
                if (c.size() >= 2 && "LIST".equalsIgnoreCase(c.arg(1))) {
                    return RespValue.array();
                }
                return unsupported(c);
            case "WAIT": {
                if (c.size() != 3) {
                    return c.wrongArity();
                }
                if (c.longArg(1) == null || c.longArg(2) == null) {
                    return c.notInteger();
                }
                RedisNode replica = c.engine.replicaNode();
                boolean masterWithReplica = replica != null && "master".equals(c.node.role);
                return RespValue.integer(masterWithReplica ? 1 : 0);
            }
            case "ACL":
                return acl(c);
            case "MEMORY":
                return memory(c);
            case "SHUTDOWN":
            case "SAVE":
            case "BGSAVE":
            case "BGREWRITEAOF":
            case "DEBUG":
            case "SLOWLOG":
            case "LATENCY":
            case "FUNCTION":
            case "MONITOR":
                return unsupported(c);
            default:
                return null;
        }
    }

    private static RespValue ping(Cmd c) {
        if (c.conn.subscribed() && c.conn.protocol == 2) {
            return RespValue.array(RespValue.bulk("pong"), RespValue.bulk(c.size() > 1 ? c.arg(1) : ""));
        }
        if (c.size() > 1) {
            return RespValue.bulk(c.arg(1));
        }
        return RespValue.simple("PONG");
    }

    private static RespValue hello(Cmd c) {
        if (c.size() >= 2) {
            Integer proto = c.intArg(1);
            if (proto == null || (proto != 2 && proto != 3)) {
                return c.error("NOPROTO unsupported protocol version");
            }
            for (int i = 2; i < c.size(); i++) {
                String option = c.arg(i).toUpperCase(Locale.ROOT);
                switch (option) {
                    case "AUTH" -> {
                        return c.error("ERR AUTH <password> called without any password configured for the default user. "
                                + "Are you sure your configuration is correct?");
                    }
                    case "SETNAME" -> {
                        if (i + 1 >= c.size()) {
                            return c.syntaxError();
                        }
                        c.conn.name = c.arg(++i);
                    }
                    default -> {
                        return c.syntaxError();
                    }
                }
            }
            c.conn.protocol = proto;
        }
        Map<String, RespValue> reply = new LinkedHashMap<>();
        reply.put("server", RespValue.bulk("redis"));
        reply.put("version", RespValue.bulk(VERSION));
        reply.put("proto", RespValue.integer(c.conn.protocol));
        reply.put("id", RespValue.integer(c.conn.id));
        reply.put("mode", RespValue.bulk(modeName(c)));
        reply.put("role", RespValue.bulk(c.node.sentinel ? "sentinel" : (c.node.isMaster() ? "master" : "replica")));
        reply.put("modules", RespValue.array());
        return RespValue.map(reply);
    }

    private static String modeName(Cmd c) {
        if (c.node.sentinel) {
            return "sentinel";
        }
        if (c.engine.mode == RedisMode.CLUSTER) {
            return "cluster";
        }
        return "standalone";
    }

    private static RespValue select(Cmd c) {
        if (c.size() != 2) {
            return c.wrongArity();
        }
        Integer index = c.intArg(1);
        if (index == null) {
            return c.notInteger();
        }
        if (c.engine.mode == RedisMode.CLUSTER && index != 0) {
            return c.error("ERR SELECT is not allowed in cluster mode");
        }
        if (index < 0 || index >= 16) {
            return c.error("ERR DB index is out of range");
        }
        c.conn.db = index;
        return c.ok();
    }

    private static RespValue client(Cmd c) {
        if (c.size() < 2) {
            return c.wrongArity();
        }
        String sub = c.arg(1).toUpperCase(Locale.ROOT);
        switch (sub) {
            case "SETINFO":
                if (c.size() != 4) {
                    return c.wrongArity();
                }
                if ("lib-name".equalsIgnoreCase(c.arg(2))) {
                    c.conn.libName = c.arg(3);
                } else if ("lib-ver".equalsIgnoreCase(c.arg(2))) {
                    c.conn.libVersion = c.arg(3);
                }
                return c.ok();
            case "SETNAME":
                if (c.size() != 3) {
                    return c.wrongArity();
                }
                c.conn.name = c.arg(2);
                return c.ok();
            case "GETNAME":
                return RespValue.bulkOrNull(c.conn.name);
            case "ID":
                return RespValue.integer(c.conn.id);
            case "INFO": {
                String line = "id=" + c.conn.id + " addr=" + c.conn.host() + ":0 name="
                        + (c.conn.name == null ? "" : c.conn.name) + " db=" + c.conn.db
                        + " sub=" + c.conn.channels.size() + " psub=" + c.conn.patterns.size()
                        + " multi=" + (c.conn.inMulti ? 0 : -1) + " resp=" + c.conn.protocol;
                return RespValue.bulk(line);
            }
            case "LIST": {
                StringBuilder sb = new StringBuilder();
                for (RedisConnection connection : c.engine.connections()) {
                    if (sb.length() > 0) {
                        sb.append('\n');
                    }
                    sb.append("id=").append(connection.id).append(" addr=").append(connection.host())
                            .append(":0 name=").append(connection.name == null ? "" : connection.name)
                            .append(" db=").append(connection.db).append(" sub=").append(connection.channels.size())
                            .append(" psub=").append(connection.patterns.size()).append(" multi=")
                            .append(connection.inMulti ? 0 : -1).append(" qbuf=0 qbuf-free=0 argv-mem=0 obl=0 oll=0 omem=0 tot-mem=0 events=r cmd=client resp=")
                            .append(connection.protocol);
                }
                return RespValue.bulk(sb.toString());
            }
            case "REPLY":
                if (c.size() >= 3 && "ON".equalsIgnoreCase(c.arg(2))) {
                    return c.ok();
                }
                return c.error("ERR CLIENT REPLY OFF/SKIP is not supported by mw-in-one");
            case "MAINT_NOTIFICATIONS":
            case "NO-EVICT":
                return c.ok();
            case "CAPA":
                return c.ok();
            case "GETREDIR":
                return RespValue.integer(-1);
            case "TRACKING":
                return c.error("ERR CLIENT TRACKING is not supported by mw-in-one");
            case "HELP":
                return RespValue.array(RespValue.bulk("CLIENT ID"), RespValue.bulk("CLIENT SETNAME <name>"),
                        RespValue.bulk("CLIENT GETNAME"), RespValue.bulk("CLIENT SETINFO <attr> <value>"),
                        RespValue.bulk("CLIENT INFO"), RespValue.bulk("CLIENT LIST"));
            default:
                return c.error("ERR unknown subcommand '" + sub.toLowerCase(Locale.ROOT) + "'. Try CLIENT HELP.");
        }
    }

    private static RespValue reset(Cmd c) {
        c.engine.unsubscribeAll(c.conn);
        c.conn.resetState();
        c.conn.db = 0;
        c.conn.name = null;
        return RespValue.simple("RESET");
    }

    private static RespValue command(Cmd c) {
        if (c.size() == 1) {
            return RespValue.array();
        }
        String sub = c.arg(1).toUpperCase(Locale.ROOT);
        switch (sub) {
            case "COUNT":
                return RespValue.integer(CommandRegistry.KNOWN.size());
            case "DOCS":
                return RespValue.map(new LinkedHashMap<>());
            case "INFO": {
                List<RespValue> entries = new ArrayList<>();
                for (int i = 2; i < c.size(); i++) {
                    entries.add(RespValue.nullArray());
                }
                return RespValue.array(entries);
            }
            case "LIST":
                return RespValue.strings(new ArrayList<>(CommandRegistry.KNOWN));
            case "GETKEYS":
                return RespValue.array();
            default:
                return RespValue.map(new LinkedHashMap<>());
        }
    }

    private static RespValue info(Cmd c) {
        List<String> sections = new ArrayList<>();
        if (c.size() > 1) {
            for (int i = 1; i < c.size(); i++) {
                sections.add(c.arg(i).toLowerCase(Locale.ROOT));
            }
            if (sections.contains("all") || sections.contains("everything") || sections.contains("default")) {
                sections.clear();
            }
        }
        StringBuilder sb = new StringBuilder();
        appendSection(sb, sections, "Server", serverInfo(c));
        appendSection(sb, sections, "Clients", clientsInfo(c));
        appendSection(sb, sections, "Memory", memoryInfo(c));
        appendSection(sb, sections, "Persistence", persistenceInfo(c));
        appendSection(sb, sections, "Stats", statsInfo(c));
        appendSection(sb, sections, "Replication", replicationInfo(c));
        appendSection(sb, sections, "CPU", "used_cpu_sys:0.000000\r\nused_cpu_user:0.000000");
        appendSection(sb, sections, "Cluster", "cluster_enabled:" + (c.engine.mode == RedisMode.CLUSTER ? 1 : 0));
        appendSection(sb, sections, "Keyspace", keyspaceInfo(c));
        return RespValue.bulk(sb.toString());
    }

    private static void appendSection(StringBuilder sb, List<String> wanted, String name, String body) {
        if (!wanted.isEmpty() && !wanted.contains(name.toLowerCase(Locale.ROOT))) {
            return;
        }
        if (sb.length() > 0) {
            sb.append("\r\n");
        }
        sb.append("# ").append(name).append("\r\n").append(body).append("\r\n");
    }

    private static String serverInfo(Cmd c) {
        long uptime = Math.max(0, (System.currentTimeMillis() - c.engine.startedAt) / 1000);
        return "redis_version:" + VERSION + "\r\n"
                + "redis_git_sha1:0\r\n"
                + "redis_git_dirty:0\r\n"
                + "redis_build_id:mw-in-one\r\n"
                + "redis_mode:" + modeName(c) + "\r\n"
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
                + "config_file:\r\n"
                + "io_threads_active:0\r\n"
                + "listener0:name=tcp,bind=*,bind=-*,port=" + c.node.port;
    }

    private static String clientsInfo(Cmd c) {
        long blocked = 0;
        return "connected_clients:" + c.engine.connections().size() + "\r\n"
                + "cluster_connections:0\r\n"
                + "maxclients:10000\r\n"
                + "client_recent_max_input_buffer:0\r\n"
                + "client_recent_max_output_buffer:0\r\n"
                + "blocked_clients:" + blocked + "\r\n"
                + "tracking_clients:0\r\n"
                + "pubsub_clients:0\r\n"
                + "watching_clients:0";
    }

    private static String memoryInfo(Cmd c) {
        return "used_memory:1024\r\nused_memory_human:1.00K\r\nused_memory_rss:1024\r\n"
                + "used_memory_peak:1024\r\nmaxmemory:0\r\nmaxmemory_policy:noeviction\r\n"
                + "mem_fragmentation_ratio:1.00";
    }

    private static String persistenceInfo(Cmd c) {
        return "loading:0\r\nrdb_changes_since_last_save:0\r\nrdb_bgsave_in_progress:0\r\n"
                + "rdb_last_save_time:" + (c.engine.startedAt / 1000) + "\r\nrdb_last_bgsave_status:ok\r\n"
                + "aof_enabled:0\r\naof_rewrite_in_progress:0\r\naof_last_bgrewrite_status:ok\r\n"
                + "aof_last_write_status:ok";
    }

    private static String statsInfo(Cmd c) {
        return "total_connections_received:" + c.conn.id + "\r\n"
                + "total_commands_processed:0\r\ninstantaneous_ops_per_sec:0\r\nrejected_connections:0\r\n"
                + "expired_keys:0\r\nevicted_keys:0\r\nkeyspace_hits:0\r\nkeyspace_misses:0\r\n"
                + "pubsub_channels:" + c.engine.activeChannels().size() + "\r\npubsub_patterns:"
                + c.engine.patternSubscriptionCount() + "\r\n";
    }

    private static String replicationInfoFor(RedisNode node, String clientHost) {
        if (node == null) {
            return "";
        }
        if ("replica".equals(node.role)) {
            RedisNode master = null;
            for (RedisNode candidate : node.engine.nodes()) {
                if ("master".equals(candidate.role)) {
                    master = candidate;
                    break;
                }
            }
            String masterHost = node.engine.advertisedHost();
            if (masterHost == null || masterHost.isBlank()) {
                masterHost = clientHost;
            }
            int masterPort = master == null ? 6379 : master.port;
            return "role:slave\r\nmaster_host:" + masterHost + "\r\nmaster_port:" + masterPort + "\r\n"
                    + "master_link_status:up\r\nmaster_last_io_seconds_ago:0\r\nmaster_sync_in_progress:0\r\n"
                    + "slave_read_repl_offset:0\r\nslave_repl_offset:0\r\nslave_priority:100\r\n"
                    + "slave_read_only:0\r\nreplica_announced:1\r\nconnected_slaves:0\r\n"
                    + "master_failover_state:no-failover\r\nmaster_replid:" + node.runId + "\r\n"
                    + "master_replid2:0000000000000000000000000000000000000000\r\nmaster_repl_offset:0\r\n"
                    + "second_repl_offset:-1\r\nrepl_backlog_active:0\r\nrepl_backlog_size:1048576\r\n"
                    + "repl_backlog_first_byte_offset:0\r\nrepl_backlog_histlen:0";
        }
        StringBuilder sb = new StringBuilder();
        sb.append("role:master\r\n");
        RedisNode replica = node.engine.replicaNode();
        if (replica != null && "master".equals(node.role)) {
            String replicaHost = node.engine.advertisedHost();
            if (replicaHost == null || replicaHost.isBlank()) {
                replicaHost = clientHost;
            }
            sb.append("connected_slaves:1\r\n");
            sb.append("slave0:ip=").append(replicaHost).append(",port=").append(replica.port)
                    .append(",state=online,offset=0,lag=0\r\n");
        } else {
            sb.append("connected_slaves:0\r\n");
        }
        sb.append("master_failover_state:no-failover\r\n");
        sb.append("master_replid:").append(node.runId).append("\r\n");
        sb.append("master_replid2:0000000000000000000000000000000000000000\r\n");
        sb.append("master_repl_offset:0\r\nsecond_repl_offset:-1\r\nrepl_backlog_active:0\r\n");
        sb.append("repl_backlog_size:1048576\r\nrepl_backlog_first_byte_offset:0\r\nrepl_backlog_histlen:0");
        return sb.toString();
    }

    private static String replicationInfo(Cmd c) {
        return replicationInfoFor(c.node, c.conn.host());
    }

    private static String keyspaceInfo(Cmd c) {
        StringBuilder sb = new StringBuilder();
        int maxDb = c.engine.mode == RedisMode.CLUSTER ? 1 : 16;
        for (int db = 0; db < maxDb; db++) {
            int keys = c.engine.store.dbsize(db);
            if (keys > 0) {
                if (sb.length() > 0) {
                    sb.append("\r\n");
                }
                sb.append("db").append(db).append(":keys=").append(keys).append(",expires=0,avg_ttl=0");
            }
        }
        return sb.toString();
    }

    private static RespValue config(Cmd c) {
        if (c.size() < 2) {
            return c.wrongArity();
        }
        String sub = c.arg(1).toUpperCase(Locale.ROOT);
        switch (sub) {
            case "GET": {
                if (c.size() < 3) {
                    return c.wrongArity();
                }
                Map<String, RespValue> result = new LinkedHashMap<>();
                for (int i = 2; i < c.size(); i++) {
                    String pattern = c.arg(i);
                    for (Map.Entry<String, String> entry : CONFIG_VALUES.entrySet()) {
                        if (RedisKeyUtil.globMatch(pattern, entry.getKey())) {
                            result.put(entry.getKey(), RespValue.bulk(entry.getValue()));
                        }
                    }
                }
                return RespValue.map(result);
            }
            case "SET":
                return c.error("ERR CONFIG SET is not supported by mw-in-one (read-only simulated configuration)");
            case "RESETSTAT":
                return c.ok();
            case "REWRITE":
                return c.error("ERR CONFIG REWRITE is not supported by mw-in-one");
            case "GETKEYS":
                return RespValue.array();
            default:
                return c.error("ERR unknown subcommand '" + sub.toLowerCase(Locale.ROOT) + "'. Try CONFIG HELP.");
        }
    }

    private static RespValue role(Cmd c) {
        if ("replica".equals(c.node.role)) {
            RedisNode master = null;
            for (RedisNode node : c.engine.nodes()) {
                if ("master".equals(node.role)) {
                    master = node;
                    break;
                }
            }
            String host = c.engine.advertisedHost();
            if (host == null || host.isBlank()) {
                host = "127.0.0.1";
            }
            return RespValue.array(RespValue.bulk("slave"), RespValue.bulk(host),
                    RespValue.integer(master == null ? 6379 : master.port), RespValue.bulk("connected"),
                    RespValue.integer(0));
        }
        List<RespValue> slaves = new ArrayList<>();
        RedisNode replica = c.engine.replicaNode();
        if (replica != null && "master".equals(c.node.role)) {
            String replicaHost = c.engine.advertisedHost();
            if (replicaHost == null || replicaHost.isBlank()) {
                replicaHost = c.conn.host();
            }
            slaves.add(RespValue.array(RespValue.bulk(replicaHost),
                    RespValue.bulk(String.valueOf(replica.port)), RespValue.integer(0)));
        }
        return RespValue.array(RespValue.bulk("master"), RespValue.integer(0), RespValue.array(slaves));
    }

    private static RespValue acl(Cmd c) {
        if (c.size() < 2) {
            return c.wrongArity();
        }
        String sub = c.arg(1).toUpperCase(Locale.ROOT);
        return switch (sub) {
            case "WHOAMI" -> RespValue.bulk("default");
            case "LIST" -> RespValue.strings(List.of("user default on nopass ~* &* +@all"));
            case "USERS" -> RespValue.strings(List.of("default"));
            case "GETUSER" -> {
                Map<String, RespValue> user = new LinkedHashMap<>();
                user.put("flags", RespValue.array(RespValue.bulk("on"), RespValue.bulk("nopass")));
                user.put("passwords", RespValue.array());
                user.put("commands", RespValue.bulk("+@all"));
                user.put("keys", RespValue.bulk("~*"));
                user.put("channels", RespValue.bulk("&*"));
                user.put("selectors", RespValue.array());
                yield RespValue.map(user);
            }
            default -> c.error("ERR ACL is not supported by mw-in-one beyond WHOAMI/LIST/USERS/GETUSER");
        };
    }

    private static RespValue memory(Cmd c) {
        if (c.size() >= 3 && "USAGE".equalsIgnoreCase(c.arg(1))) {
            RedisStore.Entry entry = c.engine.store.get(c.db(), c.arg(2));
            if (entry == null) {
                return RespValue.nullBulk();
            }
            long size = 64;
            if (RedisStore.STRING.equals(entry.type) && entry.string != null) {
                size += entry.string.length;
            } else if (RedisStore.LIST.equals(entry.type) && entry.list != null) {
                for (byte[] value : entry.list) {
                    size += 16 + value.length;
                }
            } else if (RedisStore.HASH.equals(entry.type) && entry.hash != null) {
                for (var e : entry.hash.entrySet()) {
                    size += 32 + e.getKey().length() + e.getValue().length;
                }
            } else if (RedisStore.SET.equals(entry.type) && entry.set != null) {
                for (String member : entry.set) {
                    size += 16 + member.length();
                }
            } else if (RedisStore.ZSET.equals(entry.type) && entry.zset != null) {
                for (String member : entry.zset.keySet()) {
                    size += 32 + member.length();
                }
            }
            return RespValue.integer(size);
        }
        return c.error("ERR MEMORY is not supported by mw-in-one beyond MEMORY USAGE");
    }

    private static List<String> ownedKeys(Cmd c) {
        List<String> keys = c.engine.store.keys(c.db());
        if (c.engine.mode != RedisMode.CLUSTER) {
            return keys;
        }
        List<String> owned = new ArrayList<>();
        for (String key : keys) {
            if (c.node.ownedByCluster(RedisKeyUtil.slot(key))) {
                owned.add(key);
            }
        }
        return owned;
    }

    private static RespValue flushDb(Cmd c) {
        if (c.size() > 2) {
            return c.wrongArity();
        }
        if (c.size() == 2 && !"ASYNC".equalsIgnoreCase(c.arg(1)) && !"SYNC".equalsIgnoreCase(c.arg(1))) {
            return c.syntaxError();
        }
        if (c.engine.mode == RedisMode.CLUSTER) {
            for (String key : ownedKeys(c)) {
                c.engine.store.remove(c.db(), key);
            }
        } else {
            c.engine.store.flushDb(c.db());
        }
        return c.ok();
    }

    private static RespValue unsupported(Cmd c) {
        return c.error("ERR unsupported command in mw-in-one: " + c.cmd());
    }
}
