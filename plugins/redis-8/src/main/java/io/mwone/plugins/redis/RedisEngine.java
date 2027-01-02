package io.mwone.plugins.redis;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * Shared Redis protocol engine: one in-memory dataset, pub/sub registry, blocking waiters,
 * Lua script cache and transaction/connection bookkeeping for every node of the plugin.
 * All state mutations happen while holding {@link #monitor}.
 */
final class RedisEngine {

    private static final Set<String> SUBSCRIBED_ALLOWED = Set.of(
            "SUBSCRIBE", "UNSUBSCRIBE", "PSUBSCRIBE", "PUNSUBSCRIBE", "PING", "QUIT", "RESET");

    final Object monitor = new Object();
    final RedisProperties properties;
    final RedisMode mode;
    final RedisStore store = new RedisStore();
    final BlockingManager blocking;
    final LuaEngine lua;
    final long startedAt = System.currentTimeMillis();
    private final String advertisedHost;
    private final List<RedisNode> nodes = new ArrayList<>();
    private final Map<String, Set<RedisConnection>> channelSubs = new HashMap<>();
    private final Map<String, Set<RedisConnection>> patternSubs = new HashMap<>();
    private final Map<Long, RedisConnection> connections = new LinkedHashMap<>();
    private long connectionSequence;
    private ScheduledExecutorService scheduler;
    private ScheduledFuture<?> expiryFuture;
    private volatile String serverRunId;

    RedisEngine(RedisProperties properties, String advertisedHost) {
        this.properties = properties;
        this.mode = RedisMode.parse(properties.getMode());
        this.advertisedHost = advertisedHost == null ? "" : advertisedHost.trim();
        this.blocking = new BlockingManager(this);
        this.lua = new LuaEngine(this);
    }

    void setNodes(List<RedisNode> redisNodes) {
        nodes.clear();
        nodes.addAll(redisNodes);
        if (!nodes.isEmpty()) {
            serverRunId = nodes.get(0).runId;
        }
    }

    List<RedisNode> nodes() {
        return nodes;
    }

    String advertisedHost() {
        return advertisedHost;
    }

    RedisNode nodeByPort(int port) {
        for (RedisNode node : nodes) {
            if (node.port == port) {
                return node;
            }
        }
        return null;
    }

    RedisNode masterNode() {
        for (RedisNode node : nodes) {
            if ("standalone".equals(node.role) || "master".equals(node.role)) {
                return node;
            }
        }
        return nodes.isEmpty() ? null : nodes.get(0);
    }

    RedisNode replicaNode() {
        for (RedisNode node : nodes) {
            if ("replica".equals(node.role)) {
                return node;
            }
        }
        return null;
    }

    List<RedisNode> sentinelNodes() {
        List<RedisNode> result = new ArrayList<>();
        for (RedisNode node : nodes) {
            if (node.sentinel) {
                result.add(node);
            }
        }
        return result;
    }

    synchronized void startScheduler() {
        if (scheduler != null) {
            return;
        }
        scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "redis-mw-scheduler");
            t.setDaemon(true);
            return t;
        });
        expiryFuture = scheduler.scheduleAtFixedRate(() -> {
            synchronized (monitor) {
                store.purgeExpired();
            }
        }, 100, 100, TimeUnit.MILLISECONDS);
    }

    ScheduledExecutorService scheduler() {
        return scheduler;
    }

    long nextConnectionId() {
        synchronized (monitor) {
            return ++connectionSequence;
        }
    }

    void registerConnection(RedisConnection conn) {
        synchronized (monitor) {
            connections.put(conn.id, conn);
        }
    }

    void closeConnection(RedisConnection conn) {
        synchronized (monitor) {
            connections.remove(conn.id);
            for (String channel : new ArrayList<>(conn.channels)) {
                Set<RedisConnection> set = channelSubs.get(channel);
                if (set != null) {
                    set.remove(conn);
                    if (set.isEmpty()) {
                        channelSubs.remove(channel);
                    }
                }
            }
            for (String pattern : new ArrayList<>(conn.patterns)) {
                Set<RedisConnection> set = patternSubs.get(pattern);
                if (set != null) {
                    set.remove(conn);
                    if (set.isEmpty()) {
                        patternSubs.remove(pattern);
                    }
                }
            }
            conn.channels.clear();
            conn.patterns.clear();
            blocking.cancelFor(conn);
        }
    }

    List<RedisConnection> connections() {
        return new ArrayList<>(connections.values());
    }

    void shutdown() {
        synchronized (monitor) {
            if (expiryFuture != null) {
                expiryFuture.cancel(false);
            }
            if (scheduler != null) {
                scheduler.shutdownNow();
                scheduler = null;
            }
            for (RedisConnection conn : new ArrayList<>(connections.values())) {
                conn.channel.close();
            }
            connections.clear();
            blocking.clear();
        }
    }

    String serverRunId() {
        return serverRunId;
    }

    // ------------------------------------------------------------------ index-port management views

    record KeyView(String key, String keyBase64, int db, String type, long ttlMs) {
    }

    List<KeyView> listKeys(int db, String pattern) {
        validateDb(db);
        String effectivePattern = pattern == null || pattern.isEmpty() ? "*" : pattern;
        String rawPattern = RedisKeyUtil.str(effectivePattern.getBytes(StandardCharsets.UTF_8));
        synchronized (monitor) {
            List<String> keys = store.keys(db);
            keys.sort(Comparator.naturalOrder());
            List<KeyView> result = new ArrayList<>();
            for (String key : keys) {
                if (!RedisKeyUtil.globMatch(rawPattern, key)) {
                    continue;
                }
                RedisStore.Entry entry = store.get(db, key);
                if (entry == null) {
                    continue;
                }
                byte[] raw = RedisKeyUtil.bytes(key);
                result.add(new KeyView(new String(raw, StandardCharsets.UTF_8),
                        Base64.getEncoder().encodeToString(raw), db, entry.type, store.ttlMs(db, entry)));
            }
            return result;
        }
    }

    int flushDb(int db) {
        validateDb(db);
        synchronized (monitor) {
            int removed = store.dbsize(db);
            store.flushDb(db);
            return removed;
        }
    }

    int flushAll() {
        synchronized (monitor) {
            int removed = 0;
            for (int db = 0; db < store.databaseCount(); db++) {
                removed += store.dbsize(db);
                store.flushDb(db);
            }
            return removed;
        }
    }

    private void validateDb(int db) {
        if (mode == RedisMode.CLUSTER && db != 0) {
            throw new IllegalArgumentException("only db 0 is available in cluster mode");
        }
        if (db < 0 || db >= store.databaseCount()) {
            throw new IllegalArgumentException("db must be in 0.." + (store.databaseCount() - 1) + ": " + db);
        }
    }

    // ------------------------------------------------------------------ command execution

    /**
     * Executes a command for a client connection. May send replies asynchronously (pub/sub
     * confirmations, blocking commands) and return null in that case.
     */
    RespValue execute(RedisConnection conn, RedisNode node, List<String> args) {
        synchronized (monitor) {
            if (args == null || args.isEmpty()) {
                return RespValue.error("ERR empty command");
            }
            String cmd = args.get(0).toUpperCase(Locale.ROOT);
            if ("QUIT".equals(cmd)) {
                conn.closeAfterReply = true;
                return RespValue.ok();
            }
            if (node.sentinel) {
                RespValue sentinelReply = SentinelCommands.handle(new Cmd(this, conn, node, args));
                return RespValue.isNoReply(sentinelReply) ? null : sentinelReply;
            }
            if (conn.protocol == 2 && conn.subscribed() && !SUBSCRIBED_ALLOWED.contains(cmd)) {
                return RespValue.error("ERR Can't execute '" + cmd.toLowerCase(Locale.ROOT)
                        + "': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context");
            }
            if (mode == RedisMode.CLUSTER) {
                RespValue routingError = routeError(conn, node, cmd, args);
                if (routingError != null) {
                    if (conn.inMulti) {
                        conn.multiAborted = true;
                    }
                    return routingError;
                }
            }
            boolean multiControl = "EXEC".equals(cmd) || "DISCARD".equals(cmd) || "RESET".equals(cmd);
            if (conn.inMulti && !multiControl) {
                if (CommandRegistry.DISALLOWED_IN_MULTI.contains(cmd)) {
                    conn.multiAborted = true;
                    return RespValue.error("ERR Command not allowed inside MULTI");
                }
                if (!CommandRegistry.KNOWN.contains(cmd)) {
                    conn.multiAborted = true;
                    return unknownCommand(cmd);
                }
                if (conn.multiQueue == null) {
                    conn.multiQueue = new ArrayList<>();
                }
                conn.multiQueue.add(new ArrayList<>(args));
                return RespValue.simple("QUEUED");
            }
            return dispatch(conn, node, args, false);
        }
    }

    RespValue executeFromLua(RedisConnection conn, RedisNode node, List<String> args) {
        synchronized (monitor) {
            if (args == null || args.isEmpty()) {
                return RespValue.error("ERR empty command");
            }
            return dispatch(conn, node, args, true);
        }
    }

    private RespValue dispatch(RedisConnection conn, RedisNode node, List<String> args, boolean fromLua) {
        String cmd = args.get(0).toUpperCase(Locale.ROOT);
        if (fromLua && CommandRegistry.DISALLOWED_IN_LUA.contains(cmd)) {
            return RespValue.error("ERR This Redis command is not allowed from script");
        }
        if (!CommandRegistry.KNOWN.contains(cmd)) {
            return unknownCommand(cmd);
        }
        Cmd c = new Cmd(this, conn, node, args);
        RespValue reply;
        reply = TransactionCommands.handle(c);
        if (reply != null) {
            return RespValue.isNoReply(reply) ? null : reply;
        }
        reply = ServerCommands.handle(c);
        if (reply != null) {
            return RespValue.isNoReply(reply) ? null : reply;
        }
        reply = KeyCommands.handle(c);
        if (reply != null) {
            return RespValue.isNoReply(reply) ? null : reply;
        }
        reply = StringCommands.handle(c);
        if (reply != null) {
            return RespValue.isNoReply(reply) ? null : reply;
        }
        reply = HashCommands.handle(c);
        if (reply != null) {
            return RespValue.isNoReply(reply) ? null : reply;
        }
        reply = ListCommands.handle(c);
        if (reply != null) {
            return RespValue.isNoReply(reply) ? null : reply;
        }
        reply = SetCommands.handle(c);
        if (reply != null) {
            return RespValue.isNoReply(reply) ? null : reply;
        }
        reply = ZSetCommands.handle(c);
        if (reply != null) {
            return RespValue.isNoReply(reply) ? null : reply;
        }
        reply = PubSubCommands.handle(c);
        if (reply != null) {
            return RespValue.isNoReply(reply) ? null : reply;
        }
        reply = ScriptCommands.handle(c);
        if (reply != null) {
            return RespValue.isNoReply(reply) ? null : reply;
        }
        reply = ClusterCommands.handle(c);
        if (reply != null) {
            return RespValue.isNoReply(reply) ? null : reply;
        }
        return unknownCommand(cmd);
    }

    private RespValue routeError(RedisConnection conn, RedisNode node, String cmd, List<String> args) {
        List<String> keys = CommandRegistry.keysFor(cmd, args);
        if (keys == null || keys.isEmpty()) {
            return null;
        }
        int slot = RedisKeyUtil.slot(keys.get(0));
        for (int i = 1; i < keys.size(); i++) {
            if (RedisKeyUtil.slot(keys.get(i)) != slot) {
                return RespValue.error("CROSSSLOT Keys in request don't hash to the same slot");
            }
        }
        if (node.ownedByCluster(slot)) {
            return null;
        }
        RedisNode owner = node.ownerOf(slot);
        return RespValue.error("MOVED " + slot + " " + conn.host() + ":" + owner.port);
    }

    RespValue unknownCommand(String cmd) {
        return RespValue.error("ERR unknown command '" + cmd.toLowerCase(Locale.ROOT) + "'");
    }

    void timeoutBlocked(BlockingManager.BlockOp op) {
        synchronized (monitor) {
            if (op.done) {
                return;
            }
            op.done = true;
            blocking.remove(op);
            op.conn.send(RespValue.nullArray());
        }
    }

    void signalKey(int db, String key) {
        blocking.signalKey(db, key);
    }

    // ------------------------------------------------------------------ pub/sub

    void subscribeChannel(RedisConnection conn, String channel) {
        conn.channels.add(channel);
        channelSubs.computeIfAbsent(channel, k -> new LinkedHashSet<>()).add(conn);
    }

    void unsubscribeChannel(RedisConnection conn, String channel) {
        conn.channels.remove(channel);
        Set<RedisConnection> set = channelSubs.get(channel);
        if (set != null) {
            set.remove(conn);
            if (set.isEmpty()) {
                channelSubs.remove(channel);
            }
        }
    }

    void subscribePattern(RedisConnection conn, String pattern) {
        conn.patterns.add(pattern);
        patternSubs.computeIfAbsent(pattern, k -> new LinkedHashSet<>()).add(conn);
    }

    void unsubscribePattern(RedisConnection conn, String pattern) {
        conn.patterns.remove(pattern);
        Set<RedisConnection> set = patternSubs.get(pattern);
        if (set != null) {
            set.remove(conn);
            if (set.isEmpty()) {
                patternSubs.remove(pattern);
            }
        }
    }

    void unsubscribeAll(RedisConnection conn) {
        for (String channel : new ArrayList<>(conn.channels)) {
            unsubscribeChannel(conn, channel);
        }
        for (String pattern : new ArrayList<>(conn.patterns)) {
            unsubscribePattern(conn, pattern);
        }
    }

    Set<String> activeChannels() {
        return new LinkedHashSet<>(channelSubs.keySet());
    }

    int channelSubscriberCount(String channel) {
        Set<RedisConnection> set = channelSubs.get(channel);
        return set == null ? 0 : set.size();
    }

    int patternSubscriptionCount() {
        int count = 0;
        for (Set<RedisConnection> set : patternSubs.values()) {
            count += set.size();
        }
        return count;
    }

    long publish(String channel, String message) {
        long receivers = 0;
        for (RedisConnection conn : new ArrayList<>(channelSubs.getOrDefault(channel, Set.of()))) {
            publishTo(conn, List.of(RespValue.bulk("message"), RespValue.bulk(channel), RespValue.bulk(message)));
            receivers++;
        }
        for (Map.Entry<String, Set<RedisConnection>> entry : patternSubs.entrySet()) {
            if (!RedisKeyUtil.globMatch(entry.getKey(), channel)) {
                continue;
            }
            for (RedisConnection conn : new ArrayList<>(entry.getValue())) {
                publishTo(conn, List.of(RespValue.bulk("pmessage"), RespValue.bulk(entry.getKey()),
                        RespValue.bulk(channel), RespValue.bulk(message)));
                receivers++;
            }
        }
        return receivers;
    }

    private static void publishTo(RedisConnection conn, List<RespValue> items) {
        conn.send(conn.protocol >= 3 ? RespValue.push(items) : RespValue.array(items));
    }

    // ------------------------------------------------------------------ helpers

    static List<Map.Entry<String, Double>> sortedZset(Map<String, Double> zset) {
        List<Map.Entry<String, Double>> entries = new ArrayList<>(zset.entrySet());
        entries.sort(Comparator.comparingDouble((Map.Entry<String, Double> e) -> e.getValue())
                .thenComparing(Map.Entry::getKey));
        return entries;
    }
}
