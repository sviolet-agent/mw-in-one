package io.mwone.plugins.zookeeper;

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
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * ZooKeeper 3.8.x service-registration simulator: sessions, nodes, watches and a shared
 * multi-port ensemble address facade.
 */
public class ZookeeperPlugin implements SimPlugin {

    private final ZookeeperProperties properties;
    private volatile ZookeeperServer server;

    public ZookeeperPlugin(ZookeeperProperties properties) {
        this.properties = properties;
    }

    @Override
    public PluginDescriptor descriptor() {
        return new PluginDescriptor(
                "zookeeper-3",
                "ZooKeeper",
                "3.8.8",
                "ZooKeeper 3.8.x service registration simulator: sessions, ephemeral/persistent/sequential nodes, watches and multi-port ensemble addresses backed by one in-memory data tree.",
                List.of(
                        "Session establishment, keep-alive (PING) and session expiry/close (ephemerals removed)",
                        "Persistent, ephemeral, persistent sequential and ephemeral sequential nodes",
                        "create/create2/exists/getData/setData/getChildren/getChildren2/delete/getACL/check/sync",
                        "One-shot watches and persistent/recursive watches (CuratorCache/ServiceDiscovery)",
                        "Multi-port ensemble addresses sharing data, sessions and watches"),
                List.of(
                        "multi transactions and multiRead",
                        "ACL enforcement/auth, TTL nodes, real container auto-cleanup, quotas",
                        "Persistence/snapshots, AdminServer, leader election/quorum replication",
                        "Four-letter commands beyond ruok/srvr/stat/mntr/conf/envi/isro"),
                List.of(
                        "In-memory data only; restart loses everything",
                        "Ensemble ports share one state (no quorum, replication, leader election or failover)",
                        "Container nodes are stored as ordinary persistent nodes (no auto-cleanup)",
                        "One-shot watch events raised while a session is disconnected are not replayed; clients re-register watches on reconnect"),
                50);
    }

    @Override
    public PluginPlan plan(PlanRequest request) {
        List<Integer> ports = properties.getPorts();
        if (ports == null || ports.isEmpty()) {
            throw new IllegalStateException("sim.plugins.zookeeper-3.ports must contain at least one port");
        }
        Set<Integer> seen = new HashSet<>();
        PluginPlan.Builder builder = PluginPlan.builder();
        for (int i = 0; i < ports.size(); i++) {
            Integer port = ports.get(i);
            if (port == null || port < 1 || port > 65535) {
                throw new IllegalStateException("sim.plugins.zookeeper-3.ports[" + i
                        + "] must be a valid TCP port (1-65535)");
            }
            if (!seen.add(port)) {
                throw new IllegalStateException("sim.plugins.zookeeper-3.ports contains duplicate port " + port);
            }
            builder.tcp("server-" + (i + 1), "server", port,
                    "ZooKeeper client port (ensemble members share one in-memory data tree)");
        }
        return builder.build();
    }

    @Override
    public void start(PluginRuntime runtime) throws Exception {
        List<Integer> ports = new ArrayList<>();
        for (ResolvedNode node : runtime.nodes()) {
            if ("server".equals(node.role())) {
                ports.add(node.port());
            }
        }
        ZkStore store = new ZkStore(properties.getMinSessionTimeoutMs(), properties.getMaxSessionTimeoutMs());
        ZookeeperServer zkServer = new ZookeeperServer(store, properties.getSessionSweepIntervalMs());
        zkServer.start(ports);
        this.server = zkServer;
    }

    @Override
    public void stop() {
        ZookeeperServer zkServer = this.server;
        if (zkServer != null) {
            zkServer.stop();
        }
        this.server = null;
    }

    ZkStore store() {
        ZookeeperServer zkServer = this.server;
        return zkServer == null ? null : zkServer.store();
    }

    @Override
    public PluginPresentation present(PresentationContext context) {
        List<ResolvedNode> nodes = context.runtime().nodes().stream()
                .filter(n -> "server".equals(n.role()))
                .toList();
        if (nodes.isEmpty()) {
            return new PluginPresentation(List.of());
        }
        String connectString = String.join(",", nodes.stream()
                .map(n -> context.host() + ":" + n.port())
                .toList());
        String first = context.host() + ":" + nodes.get(0).port();
        List<EndpointView> endpoints = List.of(
                new EndpointView("connect-string", connectString),
                new EndpointView("Curator / ZooKeeper", connectString),
                new EndpointView("健康检查 (ruok)", "printf ruok | nc " + context.host() + " " + nodes.get(0).port()));
        String yaml = "spring:\n  cloud:\n    zookeeper:\n      connect-string: " + connectString
                + "\n      enabled: true";
        String propertiesSnippet = "spring.cloud.zookeeper.connect-string=" + connectString
                + "\nspring.cloud.zookeeper.enabled=true";
        List<SnippetView> snippets = List.of(
                new SnippetView("Spring Cloud Zookeeper (application.yml)", yaml),
                new SnippetView("Spring Cloud Zookeeper (application.properties)", propertiesSnippet));
        String summary = nodes.size() + " 个客户端端口共享同一份内存数据树、会话表与 watch 表；"
                + "会话超时或主动关闭后临时节点消失，无选主/复制。示例地址：" + first;
        ModeView mode = new ModeView("ensemble", "ZooKeeper Server", summary, endpoints, snippets);
        return new PluginPresentation(List.of(mode), List.of(), ZookeeperManagementDocs.apis(),
                ZookeeperManagementDocs.examples(), ZookeeperManagementDocs.notes(),
                ZookeeperManagementDocs.schemas());
    }
}
