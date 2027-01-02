package io.mwone.plugins.rocketmq.grpc;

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
 * RocketMQ 5.x gRPC Proxy protocol simulator (apache.rocketmq.v2.MessagingService).
 */
public class RocketmqGrpcPlugin implements SimPlugin {

    private final RocketmqGrpcProperties properties;
    private final SimProperties simProperties;
    private volatile RocketmqGrpcServer server;

    public RocketmqGrpcPlugin(RocketmqGrpcProperties properties, SimProperties simProperties) {
        this.properties = properties;
        this.simProperties = simProperties;
    }

    @Override
    public PluginDescriptor descriptor() {
        return new PluginDescriptor(
                "rocketmq-grpc",
                "RocketMQ (gRPC)",
                "RocketMQ 5.5.1 line / rocketmq-client-java 5.2.1 (proto 2.1.2)",
                "RocketMQ 5.x gRPC Proxy v2 simulator: one plaintext gRPC port implementing "
                        + "apache.rocketmq.v2.MessagingService for route lookup, assignments, normal/delay sends, "
                        + "POP receive with receipt handles and ACK/invisible duration, telemetry settings and heartbeats.",
                List.of(
                        "Telemetry settings handshake (server returns merged subscription/producer settings)",
                        "QueryRoute / QueryAssignment for auto-created topics with configurable read/write queues",
                        "SendMessage for NORMAL and DELAY messages (single or multiple same-topic messages per request)",
                        "ReceiveMessage server-streaming POP with long polling, TAG * / A || B filtering, "
                                + "per-consumer-group visibility and delivery attempts",
                        "AckMessage, ChangeInvisibleDuration, Heartbeat, NotifyClientTermination",
                        "Explicit NOT_IMPLEMENTED protocol status for PullMessage, offsets, transactions, FIFO, "
                                + "DLQ forwarding, recall and Lite subscriptions"),
                List.of(
                        "NameServer / classic Remoting protocol (use rocketmq-remoting module)",
                        "RocketMQ gRPC Admin service, TLS, authentication/ACL, message compression negotiation",
                        "Transaction messages, FIFO/ordered consumption, priority and Lite messages",
                        "SQL92/ClassFilter filtering; only TAG expressions (* and A || B) are supported",
                        "PullMessage and offset RPCs, dead-letter/retry queues, recall, server-side auto-renew",
                        "Persistence, clustering, replication, failover, multi-broker routing"),
                List.of(
                        "All messages, consumer-group visibility/ACK state and routes live in memory; restart loses them",
                        "One gRPC endpoint and one virtual master broker; endpoint addresses come from the client's "
                                + "QueryRoute request (overridden by sim.advertised-host)",
                        "Client gRPC metadata (x-mq-*) is ignored; no authentication is enforced",
                        "Push Consumer deliveries use invisible-duration-ms and are not auto-renewed by the server; "
                                + "a very slow consumer may see a message again after the invisible period",
                        "Queue assignments are returned for each queue id 0..queue-nums-1 instead of a single -1 "
                                + "assignment; per-queue ordering is preserved, cross-queue order is not"),
                70);
    }

    @Override
    public PluginPlan plan(PlanRequest request) {
        int port = properties.getPort();
        if (port < 1 || port > 65535) {
            throw new IllegalStateException("sim.plugins.rocketmq-grpc.port must be in 1..65535");
        }
        return PluginPlan.builder()
                .tcp("grpc", "proxy", port, "RocketMQ gRPC Proxy (MessagingService v2)")
                .build();
    }

    @Override
    public void start(PluginRuntime runtime) {
        int port = runtime.nodes().stream()
                .filter(node -> "grpc".equals(node.key()) || "proxy".equals(node.role()))
                .mapToInt(ResolvedNode::port)
                .findFirst()
                .orElseThrow(() -> new IllegalStateException("RocketMQ gRPC node is not planned"));
        RocketmqGrpcBroker broker = new RocketmqGrpcBroker(properties);
        RocketmqGrpcServer grpcServer = new RocketmqGrpcServer(broker, properties,
                simProperties.getAdvertisedHost(), port);
        grpcServer.start();
        this.server = grpcServer;
    }

    @Override
    public void stop() {
        RocketmqGrpcServer current = this.server;
        if (current != null) {
            current.stop();
        }
        this.server = null;
    }

    @Override
    public PluginPresentation present(PresentationContext context) {
        ResolvedNode proxy = context.runtime().nodes().stream()
                .filter(node -> "proxy".equals(node.role()))
                .findFirst()
                .orElse(null);
        if (proxy == null) {
            return new PluginPresentation(List.of());
        }
        String endpoint = context.host() + ":" + proxy.port();
        List<EndpointView> endpoints = List.of(
                new EndpointView("gRPC endpoint (rocketmq-client-java endpoints)", endpoint),
                new EndpointView("gRPC service", "apache.rocketmq.v2.MessagingService"),
                new EndpointView("Transport", "plaintext HTTP/2 gRPC (no TLS)"));
        String snippet = "ClientConfiguration.newBuilder()\n"
                + "    .setEndpoints(\"" + endpoint + "\")\n"
                + "    .enableSsl(false) // simulator port is plaintext\n"
                + "    .setRequestTimeout(Duration.ofSeconds(3))\n"
                + "    .build();";
        List<SnippetView> snippets = List.of(
                new SnippetView("rocketmq-client-java 5.2.1 (Java client configuration)", snippet),
                new SnippetView("Default endpoint", "rocketmq.grpc.endpoint=" + endpoint));
        String summary = "1 个 gRPC 端口实现 RocketMQ 5.x Proxy v2 的 MessagingService："
                + "路由/队列分配、NORMAL 与 DELAY 发送、POP 接收（长轮询 + receipt handle + ACK/不可见期）、"
                + "Telemetry 设置握手与心跳；事务/FIFO/SQL92/Pull/位点等明确返回 NOT_IMPLEMENTED。"
                + "消息与消费状态仅保存在内存中。";
        ModeView mode = new ModeView("grpc-proxy", "RocketMQ gRPC Proxy", summary, endpoints, snippets);
        return new PluginPresentation(List.of(mode));
    }
}
