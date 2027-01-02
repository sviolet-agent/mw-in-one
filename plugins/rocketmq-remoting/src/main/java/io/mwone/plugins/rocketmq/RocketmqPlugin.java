package io.mwone.plugins.rocketmq;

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
import java.util.List;

/**
 * RocketMQ Remoting simulator: one NameServer port and one Broker port in the same process.
 */
public class RocketmqPlugin implements SimPlugin {

    private final RocketmqProperties properties;
    private final SimProperties simProperties;
    private volatile RocketmqServer server;

    public RocketmqPlugin(RocketmqProperties properties, SimProperties simProperties) {
        this.properties = properties;
        this.simProperties = simProperties;
    }

    @Override
    public PluginDescriptor descriptor() {
        return new PluginDescriptor(
                "rocketmq-remoting",
                "RocketMQ (Remoting)",
                "5.5.1",
                "RocketMQ 5.5.1-line Remoting simulator with a NameServer and a Broker port: auto-created topics, single-message send, long-poll push/pull consumption, heartbeats, consumer groups and offsets.",
                List.of(
                        "NameServer route lookup (auto-created topics, one broker, configurable queues)",
                        "SEND_MESSAGE / SEND_MESSAGE_V2 with message properties and msgId/queueOffset response",
                        "PULL_MESSAGE with long polling, PULL_NOT_FOUND / OFFSET_MOVED handling and message store encoding",
                        "Consumer heartbeat, unregister, consumer-list lookup for rebalance, GET_MAX_OFFSET / GET_MIN_OFFSET",
                        "QUERY_CONSUMER_OFFSET / UPDATE_CONSUMER_OFFSET per consumer group and queue",
                        "LOCK_BATCH_MQ / UNLOCK_BATCH_MQ queue locks for MessageListenerOrderly / ordered consumers",
                        "Delay delivery by DELAY levels 1..18 and TIMER_DELAY_MS / TIMER_DELAY_SEC / TIMER_DELIVER_MS",
                        "Broker-side SQL92 subset filtering for pulls (AND/OR/NOT, comparisons, BETWEEN, IN, "
                                + "IS [NOT] NULL, LIKE, TRUE/FALSE, single-quoted strings and numeric coercion)"),
                List.of(
                        "RocketMQ gRPC (5.x proxy protocol) - planned as a separate module",
                        "Persistence, HA/replication, broker registration, multi-broker routing",
                        "Batch send, transactional messages (half message / END_TRANSACTION / CHECK_TRANSACTION_STATE "
                                + "are rejected with REQUEST_CODE_NOT_SUPPORTED), retry/DLQ, message trace",
                        "Broker-side TAG filtering (TAG filtering is still applied by the push consumer client); "
                                + "SQL92 support is limited to the documented subset",
                        "Admin/management request codes beyond the classic producer/consumer path"),
                List.of(
                        "All messages, offsets and consumer membership live in memory; restart loses them",
                        "One NameServer and one master broker (brokerId 0); no slave, failover or VIP channel",
                        "Batch sends and transactional messages are rejected; invalid or out-of-range delay attributes "
                                + "are rejected with INVALID_PARAMETER",
                        "Messages are capped per queue (default 10000) and sends fail with SYSTEM_BUSY beyond the cap",
                        "Broadcast consumers share the same group-offset store as clustering consumers"),
                60);
    }

    @Override
    public PluginPlan plan(PlanRequest request) {
        int namesrvPort = properties.getNamesrvPort();
        int brokerPort = properties.getBrokerPort();
        if (namesrvPort < 1 || namesrvPort > 65535) {
            throw new IllegalStateException("sim.plugins.rocketmq-remoting.namesrv-port must be in 1..65535");
        }
        if (brokerPort < 1 || brokerPort > 65535) {
            throw new IllegalStateException("sim.plugins.rocketmq-remoting.broker-port must be in 1..65535");
        }
        if (namesrvPort == brokerPort) {
            throw new IllegalStateException("sim.plugins.rocketmq-remoting.namesrv-port and broker-port must differ");
        }
        return PluginPlan.builder()
                .tcp("namesrv-1", "namesrv", namesrvPort, "RocketMQ NameServer (topic route lookup)")
                .tcp("broker-1", "broker", brokerPort, "RocketMQ Broker (send, pull, heartbeats, offsets)")
                .build();
    }

    @Override
    public void start(PluginRuntime runtime) {
        int namesrvPort = 0;
        int brokerPort = 0;
        for (ResolvedNode node : runtime.nodes()) {
            if ("namesrv".equals(node.role())) {
                namesrvPort = node.port();
            } else if ("broker".equals(node.role())) {
                brokerPort = node.port();
            }
        }
        RocketmqServer rocketmqServer = new RocketmqServer(properties, simProperties.getAdvertisedHost());
        rocketmqServer.start(namesrvPort, brokerPort);
        this.server = rocketmqServer;
    }

    @Override
    public void stop() {
        RocketmqServer rocketmqServer = this.server;
        if (rocketmqServer != null) {
            rocketmqServer.stop();
        }
        this.server = null;
    }

    @Override
    public PluginPresentation present(PresentationContext context) {
        ResolvedNode namesrvNode = null;
        ResolvedNode brokerNode = null;
        for (ResolvedNode node : context.runtime().nodes()) {
            if ("namesrv".equals(node.role())) {
                namesrvNode = node;
            } else if ("broker".equals(node.role())) {
                brokerNode = node;
            }
        }
        if (namesrvNode == null || brokerNode == null) {
            return new PluginPresentation(List.of());
        }
        String namesrv = context.host() + ":" + namesrvNode.port();
        String broker = context.host() + ":" + brokerNode.port();
        List<EndpointView> endpoints = List.of(
                new EndpointView("rocketmq.name-server", namesrv),
                new EndpointView("NameServer address", namesrv),
                new EndpointView("Broker address", broker));
        String yaml = "rocketmq:\n  name-server: " + namesrv + "\n  producer:\n    group: my-producer-group";
        String propertiesSnippet = "rocketmq.name-server=" + namesrv + "\nrocketmq.producer.group=my-producer-group";
        List<SnippetView> snippets = List.of(
                new SnippetView("rocketmq-spring-boot-starter (application.yml)", yaml),
                new SnippetView("rocketmq-spring-boot-starter (application.properties)", propertiesSnippet));
        String summary = "1 个 NameServer 端口 + 1 个 Broker 端口共享同一份内存队列与消费位点；"
                + "topic 自动创建，支持经典 4.x/5.x Remoting 客户端的发送、长轮询消费、心跳与位点；无持久化/事务/重试/广播。";
        ModeView mode = new ModeView("single", "RocketMQ (Remoting)", summary, endpoints, snippets);
        return new PluginPresentation(List.of(mode), List.of(), RocketmqManagementDocs.apis(),
                RocketmqManagementDocs.examples(), RocketmqManagementDocs.notes(),
                RocketmqManagementDocs.schemas());
    }

    RocketmqServer server() {
        return server;
    }

    RocketmqBroker broker() {
        RocketmqServer current = server;
        return current == null ? null : current.broker();
    }
}
