package io.mwone.plugins.rocketmq;

import java.net.InetSocketAddress;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * NameServer role: answers topic route queries with a single synthesized broker route. Any topic
 * is auto-created on first use so producer/consumer clients do not need topic administration.
 */
final class RocketmqNamesrv {

    private final String advertisedHost;
    private final RocketmqProperties properties;

    RocketmqNamesrv(RocketmqProperties properties, String advertisedHost) {
        this.properties = properties;
        this.advertisedHost = advertisedHost;
    }

    RemotingCodec.Response handle(RemotingCodec.Request request, RemotingConnection connection) {
        switch (request.code()) {
            case 105: // GET_ROUTEINFO_BY_TOPIC
                return routeResponse(request, connection);
            default:
                return RemotingCodec.Response.error(RemotingCodec.RESPONSE_REQUEST_CODE_NOT_SUPPORTED,
                        "request code " + request.code() + " is not supported by mw-in-one NameServer");
        }
    }

    private RemotingCodec.Response routeResponse(RemotingCodec.Request request, RemotingConnection connection) {
        String topic = RemotingCodec.ext(request, "topic");
        if (topic == null || topic.isBlank()) {
            return RemotingCodec.Response.error(RemotingCodec.RESPONSE_TOPIC_NOT_EXIST,
                    "No topic route info in name server for the topic: ");
        }
        String host = resolveHost(connection);
        String brokerAddress = host + ":" + properties.getBrokerPort();
        int queues = Math.max(1, properties.getQueueNums());

        Map<String, Object> queueData = new LinkedHashMap<>();
        queueData.put("brokerName", properties.getBrokerName());
        queueData.put("readQueueNums", queues);
        queueData.put("writeQueueNums", queues);
        queueData.put("perm", 6); // READ | WRITE
        queueData.put("topicSysFlag", 0);

        Map<String, Object> brokerAddrs = new LinkedHashMap<>();
        brokerAddrs.put("0", brokerAddress);
        Map<String, Object> brokerData = new LinkedHashMap<>();
        brokerData.put("cluster", properties.getCluster());
        brokerData.put("brokerName", properties.getBrokerName());
        brokerData.put("brokerAddrs", brokerAddrs);

        Map<String, Object> route = new LinkedHashMap<>();
        route.put("orderTopicConf", null);
        route.put("queueDatas", List.of(queueData));
        route.put("brokerDatas", List.of(brokerData));
        route.put("filterServerTable", Map.of());

        return RemotingCodec.Response.ok(Map.of(), RemotingCodec.jsonBytes(route));
    }

    private String resolveHost(RemotingConnection connection) {
        if (advertisedHost != null && !advertisedHost.isBlank()) {
            String h = advertisedHost.trim();
            if (h.startsWith("[") && h.endsWith("]")) {
                h = h.substring(1, h.length() - 1);
            }
            return h;
        }
        if (connection != null && connection.channel().localAddress() instanceof InetSocketAddress addr
                && addr.getAddress() != null) {
            return addr.getAddress().getHostAddress();
        }
        return "127.0.0.1";
    }
}