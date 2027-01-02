package io.mwone.plugins.redis;

import io.mwone.core.config.SimProperties;
import io.mwone.core.plugin.EndpointView;
import io.mwone.core.plugin.ModeView;
import io.mwone.core.plugin.PlanRequest;
import io.mwone.core.plugin.PluginDescriptor;
import io.mwone.core.plugin.PluginPlan;
import io.mwone.core.plugin.PluginPresentation;
import io.mwone.core.plugin.PluginRuntime;
import io.mwone.core.plugin.PresentationContext;
import io.mwone.core.plugin.ResolvedNode;
import io.mwone.core.plugin.SimPlugin;
import io.mwone.core.plugin.SnippetView;
import io.mwone.core.web.AddressResolver;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.util.ArrayList;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Redis 8 plugin: standalone, sentinel or cluster deployment shape over one shared engine.
 */
public class RedisPlugin implements SimPlugin {

    private static final Logger LOG = LoggerFactory.getLogger(RedisPlugin.class);

    private final RedisProperties properties;
    private final SimProperties simProperties;
    private RedisEngine engine;
    private EventLoopGroup boss;
    private EventLoopGroup worker;
    private List<RedisNodeServer> servers = List.of();

    public RedisPlugin(RedisProperties properties, SimProperties simProperties) {
        this.properties = properties;
        this.simProperties = simProperties;
    }

    RedisEngine engine() {
        return engine;
    }

    @Override
    public PluginDescriptor descriptor() {
        return new PluginDescriptor(
                "redis-8",
                "Redis 8",
                "Redis 8.6.10 line (RESP2 / RESP3)",
                "In-memory Redis simulator for local development: one JAR serves standalone, sentinel or cluster "
                        + "topologies on multiple ports with common data types, TTL, Pub/Sub, transactions and Lua.",
                List.of(
                        "RESP2 and RESP3 (HELLO 2/3), binary-safe keys/values, 16 databases in standalone/sentinel",
                        "Strings, hashes, lists (incl. blocking BLPOP/BRPOP/BLMOVE), sets, sorted sets with score/lex ranges",
                        "TTL/expiry, SCAN, MULTI/EXEC/WATCH, Pub/Sub, CLIENT/INFO/CONFIG read commands",
                        "Lua EVAL/EVALSHA with redis.call/pcall, cjson, struct and bit; Redisson lock/map/list/queue/bucket basics",
                        "Sentinel discovery (SENTINEL MASTER/REPLICAS/SENTINELS/GET-MASTER-ADDR-BY-NAME/CKQUORUM)",
                        "Cluster discovery (CLUSTER NODES/SLOTS/SHARDS/INFO) with fixed slot split and MOVED/CROSSSLOT"),
                List.of(
                        "Disk persistence (RDB/AOF), replication, failover, Cluster bus, resharding, ACL/RBAC, TLS",
                        "Streams, HyperLogLog, GEO, modules, keyspace notifications, client-side caching/tracking, cmsgpack",
                        "Administration commands such as SAVE/BGSAVE, DEBUG, MONITOR, SLOWLOG and CONFIG SET (standard errors)"),
                List.of(
                        "Data lives in memory only and is lost on restart; intended for small datasets",
                        "Sentinel and Cluster are address-level simulations: nodes share one state, topology is static, no failover",
                        "Replica nodes share state and accept writes (no read-only replica semantics)",
                        "Lua always observes RESP2-style replies and cannot call blocking, pub/sub or admin commands"),
                30);
    }

    @Override
    public PluginPlan plan(PlanRequest request) {
        RedisMode mode = RedisMode.parse(properties.getMode());
        PluginPlan.Builder builder = PluginPlan.builder();
        switch (mode) {
            case STANDALONE -> builder.tcp("standalone", "standalone", properties.getPort(), "Redis standalone node");
            case SENTINEL -> {
                RedisProperties.Sentinel sentinel = properties.getSentinel();
                if (sentinel.getSentinelPorts() == null || sentinel.getSentinelPorts().isEmpty()) {
                    throw new IllegalStateException("sim.plugins.redis-8.sentinel.sentinel-ports must contain at least one port");
                }
                builder.tcp("master", "master", sentinel.getMasterPort(), "Redis master");
                builder.tcp("replica", "replica", sentinel.getReplicaPort(), "Redis replica (shared state, writable)");
                int index = 1;
                for (Integer port : sentinel.getSentinelPorts()) {
                    if (port == null) {
                        throw new IllegalStateException("sim.plugins.redis-8.sentinel.sentinel-ports contains a null port");
                    }
                    builder.tcp("sentinel-" + index, "sentinel", port, "Redis Sentinel (static topology)");
                    index++;
                }
            }
            case CLUSTER -> {
                List<Integer> ports = properties.getCluster().getPorts();
                if (ports == null || ports.isEmpty()) {
                    throw new IllegalStateException("sim.plugins.redis-8.cluster.ports must contain at least one port");
                }
                if (ports.size() > 16384) {
                    throw new IllegalStateException("sim.plugins.redis-8.cluster.ports cannot exceed 16384 nodes");
                }
                int index = 0;
                for (Integer port : ports) {
                    if (port == null) {
                        throw new IllegalStateException("sim.plugins.redis-8.cluster.ports contains a null port");
                    }
                    int[] range = slotRange(index, ports.size());
                    builder.tcp("node-" + (index + 1), "cluster-node", port,
                            "Redis Cluster node (slots " + range[0] + "-" + range[1] + ")");
                    index++;
                }
            }
            default -> throw new IllegalStateException("Unsupported Redis mode: " + mode);
        }
        return builder.build();
    }

    @Override
    public void start(PluginRuntime runtime) {
        String advertised = simProperties.getAdvertisedHost();
        if (advertised != null && !advertised.isBlank()) {
            advertised = AddressResolver.normalizeHost(advertised);
            if (advertised.startsWith("[") && advertised.endsWith("]")) {
                advertised = advertised.substring(1, advertised.length() - 1);
            }
        } else {
            advertised = "";
        }
        engine = new RedisEngine(properties, advertised);
        List<RedisNode> nodes = buildNodes(runtime);
        engine.setNodes(nodes);
        engine.startScheduler();
        LOG.info("Redis 8 simulator starting: mode={}, nodes={}", RedisMode.parse(properties.getMode()),
                runtime.nodes().stream()
                        .map(n -> n.key() + ":" + n.port())
                        .toList());
        boss = new NioEventLoopGroup(1, new DefaultThreadFactory("redis-mw-boss", true));
        worker = new NioEventLoopGroup(2, new DefaultThreadFactory("redis-mw-io", true));
        try {
            servers = RedisNodeServer.startAll(nodes, boss, worker);
        } catch (RuntimeException e) {
            shutdownNetty();
            engine.shutdown();
            engine = null;
            throw e;
        }
    }

    @Override
    public void stop() {
        for (RedisNodeServer server : servers) {
            server.close();
        }
        servers = List.of();
        shutdownNetty();
        if (engine != null) {
            engine.shutdown();
            engine = null;
        }
    }

    private void shutdownNetty() {
        if (boss != null) {
            boss.shutdownGracefully();
            boss = null;
        }
        if (worker != null) {
            worker.shutdownGracefully();
            worker = null;
        }
    }

    private List<RedisNode> buildNodes(PluginRuntime runtime) {
        RedisMode mode = RedisMode.parse(properties.getMode());
        List<RedisNode> nodes = new ArrayList<>();
        switch (mode) {
            case STANDALONE -> nodes.add(new RedisNode(engine, "standalone", "standalone",
                    runtime.port("standalone"), false, -1, -1));
            case SENTINEL -> {
                nodes.add(new RedisNode(engine, "master", "master", runtime.port("master"), false, -1, -1));
                nodes.add(new RedisNode(engine, "replica", "replica", runtime.port("replica"), false, -1, -1));
                for (ResolvedNode node : runtime.nodes()) {
                    if ("sentinel".equals(node.role())) {
                        nodes.add(new RedisNode(engine, node.key(), "sentinel", node.port(), true, -1, -1));
                    }
                }
            }
            case CLUSTER -> {
                List<ResolvedNode> clusterNodes = runtime.nodes().stream()
                        .filter(n -> "cluster-node".equals(n.role())).toList();
                for (int i = 0; i < clusterNodes.size(); i++) {
                    ResolvedNode node = clusterNodes.get(i);
                    int[] range = slotRange(i, clusterNodes.size());
                    nodes.add(new RedisNode(engine, node.key(), "cluster-node", node.port(), false, range[0], range[1]));
                }
            }
            default -> throw new IllegalStateException("Unsupported Redis mode: " + mode);
        }
        return nodes;
    }

    private static int[] slotRange(int index, int count) {
        int start = (int) ((long) index * 16384 / count);
        int end = (int) ((long) (index + 1) * 16384 / count) - 1;
        return new int[]{start, end};
    }

    @Override
    public PluginPresentation present(PresentationContext context) {
        RedisMode mode = RedisMode.parse(properties.getMode());
        List<ResolvedNode> nodes = context.runtime().nodes();
        String host = context.host();
        String hostValue = host.startsWith("[") && host.endsWith("]") ? host.substring(1, host.length() - 1) : host;
        List<EndpointView> endpoints = new ArrayList<>();
        List<SnippetView> snippets = new ArrayList<>();
        String modeId;
        String modeName;
        String summary;
        switch (mode) {
            case STANDALONE -> {
                String address = context.hostPort("standalone");
                String url = "redis://" + address;
                int port = context.port("standalone");
                modeId = "standalone";
                modeName = "Standalone";
                summary = "单机 Redis 节点；支持 16 个 DB、常用数据结构、TTL、Pub/Sub、事务与 Lua。";
                endpoints.add(new EndpointView("Redis URL", url));
                endpoints.add(new EndpointView("host:port", address));
                endpoints.add(new EndpointView("spring.data.redis.host", hostValue));
                endpoints.add(new EndpointView("spring.data.redis.port", String.valueOf(port)));
                snippets.add(new SnippetView("Spring Boot (application.properties)",
                        "spring.data.redis.host=" + hostValue + "\nspring.data.redis.port=" + port));
                snippets.add(new SnippetView("Spring Boot (application.yml)",
                        "spring:\n  data:\n    redis:\n      host: " + hostValue + "\n      port: " + port));
                snippets.add(new SnippetView("Redisson (Java)",
                        "Config config = new Config();\nconfig.useSingleServer().setAddress(\"" + url + "\");\n"
                                + "RedissonClient client = Redisson.create(config);"));
            }
            case SENTINEL -> {
                RedisProperties.Sentinel sentinel = properties.getSentinel();
                List<ResolvedNode> sentinelNodes = nodes.stream().filter(n -> "sentinel".equals(n.role())).toList();
                String sentinelCsv = String.join(",", sentinelNodes.stream().map(n -> context.hostPort(n.key())).toList());
                String masterAddress = context.hostPort("master");
                String replicaAddress = context.hostPort("replica");
                modeId = "sentinel";
                modeName = "Sentinel";
                summary = sentinelNodes.size() + " 个哨兵 + 1 主 1 从（共 " + (sentinelNodes.size() + 2)
                        + " 端口）共享同一份内存数据；主从都可读写，不做复制与故障转移，拓扑固定。";
                endpoints.add(new EndpointView("哨兵节点 (spring.data.redis.sentinel.nodes)", sentinelCsv));
                endpoints.add(new EndpointView("master name", sentinel.getMasterName()));
                endpoints.add(new EndpointView("主节点", masterAddress));
                endpoints.add(new EndpointView("从节点", replicaAddress));
                endpoints.add(new EndpointView("Redis URL (master)", "redis://" + masterAddress));
                snippets.add(new SnippetView("Spring Boot (application.properties)",
                        "spring.data.redis.sentinel.master=" + sentinel.getMasterName()
                                + "\nspring.data.redis.sentinel.nodes=" + sentinelCsv));
                snippets.add(new SnippetView("Spring Boot (application.yml)",
                        "spring:\n  data:\n    redis:\n      sentinel:\n        master: " + sentinel.getMasterName()
                                + "\n        nodes: " + sentinelCsv));
                List<String> sentinelUrls = sentinelNodes.stream()
                        .map(n -> "\"redis://" + context.hostPort(n.key()) + "\"").toList();
                snippets.add(new SnippetView("Redisson (Java)",
                        "Config config = new Config();\nconfig.useSentinelServers()\n    .setMasterName(\""
                                + sentinel.getMasterName() + "\")\n    .addSentinelAddress(" + String.join(", ", sentinelUrls)
                                + ");\nRedissonClient client = Redisson.create(config);"));
            }
            case CLUSTER -> {
                List<ResolvedNode> clusterNodes = nodes.stream().filter(n -> "cluster-node".equals(n.role())).toList();
                String nodeCsv = String.join(",", clusterNodes.stream().map(n -> context.hostPort(n.key())).toList());
                StringBuilder ranges = new StringBuilder();
                for (int i = 0; i < clusterNodes.size(); i++) {
                    if (i > 0) {
                        ranges.append(" / ");
                    }
                    int[] range = slotRange(i, clusterNodes.size());
                    ranges.append(range[0]).append('-').append(range[1]);
                }
                modeId = "cluster";
                modeName = "Cluster";
                summary = "3 节点 Cluster 共享同一份内存数据；槽位固定均分（" + ranges
                        + "），客户端通过 CLUSTER NODES/SLOTS/SHARDS 发现路由，跨槽返回 MOVED/CROSSSLOT。";
                endpoints.add(new EndpointView("集群种子节点 (spring.data.redis.cluster.nodes)", nodeCsv));
                endpoints.add(new EndpointView("首节点 URL", "redis://" + context.hostPort(clusterNodes.get(0).key())));
                endpoints.add(new EndpointView("槽位划分", ranges.toString()));
                snippets.add(new SnippetView("Spring Boot (application.properties)",
                        "spring.data.redis.cluster.nodes=" + nodeCsv));
                snippets.add(new SnippetView("Spring Boot (application.yml)",
                        "spring:\n  data:\n    redis:\n      cluster:\n        nodes: " + nodeCsv));
                List<String> nodeUrls = clusterNodes.stream()
                        .map(n -> "\"redis://" + context.hostPort(n.key()) + "\"").toList();
                snippets.add(new SnippetView("Redisson (Java)",
                        "Config config = new Config();\nconfig.useClusterServers()\n    .addNodeAddress("
                                + String.join(", ", nodeUrls) + ");\nRedissonClient client = Redisson.create(config);"));
            }
            default -> throw new IllegalStateException("Unsupported Redis mode: " + mode);
        }
        return new PluginPresentation(List.of(new ModeView(modeId, modeName, summary, endpoints, snippets)),
                List.of(), RedisManagementDocs.apis(), RedisManagementDocs.examples(),
                RedisManagementDocs.notes(), RedisManagementDocs.schemas());
    }
}
