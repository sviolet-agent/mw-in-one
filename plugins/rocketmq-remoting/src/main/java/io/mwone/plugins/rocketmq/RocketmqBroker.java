package io.mwone.plugins.rocketmq;

import java.io.ByteArrayOutputStream;
import java.net.Inet4Address;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.zip.CRC32;
import tools.jackson.databind.JsonNode;

/**
 * Broker role: in-memory queues, send/pull (with long polling), consumer heartbeats/group
 * membership and consumer-offset storage.
 */
final class RocketmqBroker {

    private static final int MESSAGE_MAGIC_CODE = -626843481;
    private static final char PROPERTY_SEPARATOR = '\u0001';
    private static final char NAME_VALUE_SEPARATOR = '\u0002';
    private static final String UNIQ_KEY = "UNIQ_KEY";

    private final RocketmqProperties properties;
    private final ScheduledExecutorService timer;
    private final Object lock = new Object();
    private final Map<String, TopicQueues> topics = new HashMap<>();
    private final Map<String, Map<String, Long>> consumerOffsets = new HashMap<>();
    private final Map<String, Map<String, Long>> consumers = new HashMap<>();
    private final Map<String, Set<String>> clientGroups = new HashMap<>();
    private final Map<String, List<PullWaiter>> pullWaiters = new HashMap<>();
    private final AtomicLong messageSeq = new AtomicLong();
    private long commitLogOffset;

    RocketmqBroker(RocketmqProperties properties, ScheduledExecutorService timer) {
        this.properties = properties;
        this.timer = timer;
    }

    RemotingCodec.Response handle(RemotingConnection connection, RemotingCodec.Request request,
                                  InetSocketAddress remoteAddress) {
        List<Outbound> outbound = new ArrayList<>();
        RemotingCodec.Response response;
        synchronized (lock) {
            response = handleLocked(connection, request, remoteAddress, outbound);
        }
        for (Outbound o : outbound) {
            o.send();
        }
        return response;
    }

    private RemotingCodec.Response handleLocked(RemotingConnection connection, RemotingCodec.Request request,
                                                InetSocketAddress remoteAddress, List<Outbound> outbound) {
        switch (request.code()) {
            case 10: // SEND_MESSAGE
            case 310: // SEND_MESSAGE_V2
                return sendLocked(connection, request, remoteAddress, outbound);
            case 11: // PULL_MESSAGE
                return pullLocked(connection, request, outbound);
            case 14: // QUERY_CONSUMER_OFFSET
                return queryConsumerOffset(request);
            case 15: // UPDATE_CONSUMER_OFFSET
                return updateConsumerOffset(request);
            case 30: // GET_MAX_OFFSET
                return maxOffset(request);
            case 31: // GET_MIN_OFFSET
                return minOffset(request);
            case 34: // HEART_BEAT
                return heartbeat(connection, request);
            case 35: // UNREGISTER_CLIENT
                return unregisterClient(request);
            case 38: // GET_CONSUMER_LIST_BY_GROUP
                return consumerList(request);
            case 46: // CHECK_CLIENT_CONFIG
                return RemotingCodec.Response.ok(Map.of(), null);
            case 36: // CONSUMER_SEND_MSG_BACK
                return RemotingCodec.Response.error(RemotingCodec.RESPONSE_REQUEST_CODE_NOT_SUPPORTED,
                        "CONSUMER_SEND_MSG_BACK is not supported by mw-in-one broker");
            default:
                return RemotingCodec.Response.error(RemotingCodec.RESPONSE_REQUEST_CODE_NOT_SUPPORTED,
                        "request code " + request.code() + " is not supported by mw-in-one broker");
        }
    }

    // ------------------------------------------------------------------ send

    private RemotingCodec.Response sendLocked(RemotingConnection connection, RemotingCodec.Request request,
                                              InetSocketAddress remoteAddress, List<Outbound> outbound) {
        Map<String, String> ext = request.extFields();
        String topic = RemotingCodec.mapString(ext, "topic", "b");
        Integer queueIdValue = RemotingCodec.mapInt(ext, "queueId", "e");
        int queueId = queueIdValue == null ? 0 : queueIdValue;
        int sysFlag = valueOrZero(RemotingCodec.mapInt(ext, "sysFlag", "f"));
        long bornTimestamp = valueOrZero(RemotingCodec.mapLong(ext, "bornTimestamp", "g"));
        int flag = valueOrZero(RemotingCodec.mapInt(ext, "flag", "h"));
        String props = RemotingCodec.mapString(ext, "properties", "i");
        if (props == null) {
            props = "";
        }
        int reconsumeTimes = valueOrZero(RemotingCodec.mapInt(ext, "reconsumeTimes", "j"));
        boolean batch = RemotingCodec.mapString(ext, "batch", "m") != null
                && Boolean.parseBoolean(RemotingCodec.mapString(ext, "batch", "m").trim());
        if (topic == null || topic.isBlank()) {
            return RemotingCodec.Response.error(RemotingCodec.RESPONSE_INVALID_PARAMETER,
                    "topic is required for SEND_MESSAGE");
        }
        if (batch) {
            return RemotingCodec.Response.error(RemotingCodec.RESPONSE_REQUEST_CODE_NOT_SUPPORTED,
                    "batch messages are not supported by mw-in-one broker");
        }
        if (topic.getBytes(StandardCharsets.UTF_8).length > 127) {
            return RemotingCodec.Response.error(RemotingCodec.RESPONSE_INVALID_PARAMETER,
                    "topic is too long (max 127 UTF-8 bytes)");
        }
        int queueNums = Math.max(1, propertiesQueueNums());
        if (queueId < 0 || queueId >= queueNums) {
            return RemotingCodec.Response.error(RemotingCodec.RESPONSE_INVALID_PARAMETER,
                    "queueId " + queueId + " is out of range [0, " + (queueNums - 1) + "]");
        }
        TopicQueues tq = ensureTopicLocked(topic);
        List<StoredMessage> queue = tq.queues.get(queueId);
        if (queue.size() >= Math.max(1, properties.getMaxMessagesPerQueue())) {
            return RemotingCodec.Response.error(RemotingCodec.RESPONSE_SYSTEM_BUSY,
                    "topic queue is full (sim.plugins.rocketmq-remoting.max-messages-per-queue="
                            + properties.getMaxMessagesPerQueue() + ")");
        }
        long now = System.currentTimeMillis();
        long queueOffset = queue.size();
        byte[] body = request.body() == null ? new byte[0] : request.body();
        String msgId = propertyValue(props, UNIQ_KEY);
        if (msgId == null || msgId.isBlank()) {
            msgId = String.format("%016X%016X", now, messageSeq.incrementAndGet());
        }
        StoredMessage message = new StoredMessage();
        message.topic = topic;
        message.queueId = queueId;
        message.body = body;
        message.flag = flag;
        message.sysFlag = sysFlag;
        message.bornTimestamp = bornTimestamp > 0 ? bornTimestamp : now;
        message.bornHost = hostBytes(remoteAddress, 0);
        message.storeTimestamp = now;
        message.storeHost = hostBytes(localAddress(connection), properties.getBrokerPort());
        message.reconsumeTimes = reconsumeTimes;
        message.properties = props;
        message.queueOffset = queueOffset;
        message.commitLogOffset = commitLogOffset++;
        queue.add(message);

        Map<String, String> responseExt = new LinkedHashMap<>();
        responseExt.put("msgId", msgId);
        responseExt.put("queueId", String.valueOf(queueId));
        responseExt.put("queueOffset", String.valueOf(queueOffset));

        wakeWaitersLocked(topic, queueId, outbound);
        return RemotingCodec.Response.ok(responseExt, null);
    }

    private int propertiesQueueNums() {
        return Math.max(1, properties.getQueueNums());
    }

    // ------------------------------------------------------------------ pull

    private RemotingCodec.Response pullLocked(RemotingConnection connection, RemotingCodec.Request request,
                                              List<Outbound> outbound) {
        Map<String, String> ext = request.extFields();
        String topic = RemotingCodec.ext(request, "topic");
        Integer queueIdValue = RemotingCodec.mapInt(ext, "queueId");
        int queueId = queueIdValue == null ? 0 : queueIdValue;
        Long offsetValue = RemotingCodec.mapLong(ext, "queueOffset");
        long offset = offsetValue == null ? 0 : offsetValue;
        Integer maxMsgNumsValue = RemotingCodec.mapInt(ext, "maxMsgNums");
        int maxMsgNums = maxMsgNumsValue == null ? 32 : Math.max(1, Math.min(64, maxMsgNumsValue));
        long suspendTimeout = valueOrZero(RemotingCodec.mapLong(ext, "suspendTimeoutMillis"));
        int queueNums = propertiesQueueNums();
        if (topic == null || topic.isBlank()) {
            return RemotingCodec.Response.error(RemotingCodec.RESPONSE_INVALID_PARAMETER,
                    "topic is required for PULL_MESSAGE");
        }
        if (queueId < 0 || queueId >= queueNums) {
            return RemotingCodec.Response.error(RemotingCodec.RESPONSE_INVALID_PARAMETER,
                    "queueId " + queueId + " is out of range [0, " + (queueNums - 1) + "]");
        }
        TopicQueues tq = ensureTopicLocked(topic);
        List<StoredMessage> queue = tq.queues.get(queueId);
        long maxOffset = queue.size();
        if (offset < 0 || offset > maxOffset) {
            return RemotingCodec.Response.error(RemotingCodec.RESPONSE_PULL_OFFSET_MOVED,
                    "request offset " + offset + " out of range, max offset " + maxOffset,
                    pullExt(maxOffset, 0, maxOffset));
        }
        if (offset < maxOffset) {
            int count = (int) Math.min(maxMsgNums, maxOffset - offset);
            byte[] body = encodeMessages(queue, (int) offset, count);
            return RemotingCodec.Response.ok(pullExt(offset + count, 0, maxOffset), body);
        }
        long holdMs = Math.min(Math.max(0, suspendTimeout), Math.max(0, properties.getMaxPullHoldMs()));
        if (holdMs <= 0) {
            return RemotingCodec.Response.error(RemotingCodec.RESPONSE_PULL_NOT_FOUND,
                    "no matched message", pullExt(maxOffset, 0, maxOffset));
        }
        PullWaiter waiter = new PullWaiter(connection, request.opaque(), request.version(), topic, queueId,
                offset, maxMsgNums);
        pullWaiters.computeIfAbsent(waiter.queueKey(), k -> new ArrayList<>()).add(waiter);
        waiter.timeoutFuture = timer.schedule(() -> onPullTimeout(waiter), holdMs, TimeUnit.MILLISECONDS);
        return null; // response is sent when a message arrives or the long poll times out
    }

    private void wakeWaitersLocked(String topic, int queueId, List<Outbound> outbound) {
        String key = topic + "@" + queueId;
        List<PullWaiter> waiters = pullWaiters.get(key);
        if (waiters == null || waiters.isEmpty()) {
            return;
        }
        List<StoredMessage> queue = topics.get(topic).queues.get(queueId);
        long maxOffset = queue.size();
        for (PullWaiter waiter : new ArrayList<>(waiters)) {
            if (waiter.done || waiter.offset >= maxOffset) {
                continue;
            }
            waiter.done = true;
            waiters.remove(waiter);
            if (waiter.timeoutFuture != null) {
                waiter.timeoutFuture.cancel(false);
            }
            int count = (int) Math.min(waiter.maxMsgNums, maxOffset - waiter.offset);
            byte[] body = encodeMessages(queue, (int) waiter.offset, count);
            RemotingCodec.Response response = RemotingCodec.Response.ok(
                    pullExt(waiter.offset + count, 0, maxOffset), body);
            outbound.add(new Outbound(waiter.connection, waiter.opaque, waiter.version, response));
        }
        if (waiters.isEmpty()) {
            pullWaiters.remove(key);
        }
    }

    private void onPullTimeout(PullWaiter waiter) {
        RemotingCodec.Response response;
        synchronized (lock) {
            if (waiter.done) {
                return;
            }
            waiter.done = true;
            List<PullWaiter> waiters = pullWaiters.get(waiter.queueKey());
            if (waiters != null) {
                waiters.remove(waiter);
                if (waiters.isEmpty()) {
                    pullWaiters.remove(waiter.queueKey());
                }
            }
            long maxOffset = maxOffsetLocked(waiter.topic, waiter.queueId);
            response = RemotingCodec.Response.error(RemotingCodec.RESPONSE_PULL_NOT_FOUND,
                    "no matched message", pullExt(maxOffset, 0, maxOffset));
        }
        waiter.connection.sendResponse(waiter.opaque, waiter.version, response);
    }

    private Map<String, String> pullExt(long nextBeginOffset, long minOffset, long maxOffset) {
        Map<String, String> ext = new LinkedHashMap<>();
        ext.put("nextBeginOffset", String.valueOf(nextBeginOffset));
        ext.put("minOffset", String.valueOf(minOffset));
        ext.put("maxOffset", String.valueOf(maxOffset));
        ext.put("suggestWhichBrokerId", "0");
        ext.put("offsetDelta", "0");
        return ext;
    }

    private long maxOffsetLocked(String topic, int queueId) {
        TopicQueues tq = topics.get(topic);
        if (tq == null || queueId < 0 || queueId >= tq.queues.size()) {
            return 0;
        }
        return tq.queues.get(queueId).size();
    }

    private byte[] encodeMessages(List<StoredMessage> queue, int from, int count) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (int i = 0; i < count; i++) {
            byte[] encoded = queue.get(from + i).encode();
            out.write(encoded, 0, encoded.length);
        }
        return out.toByteArray();
    }

    // ------------------------------------------------------------------ offsets / consumers

    private RemotingCodec.Response queryConsumerOffset(RemotingCodec.Request request) {
        Map<String, String> ext = request.extFields();
        String group = RemotingCodec.mapString(ext, "consumerGroup");
        String topic = RemotingCodec.mapString(ext, "topic");
        Integer queueIdValue = RemotingCodec.mapInt(ext, "queueId");
        if (group == null || topic == null || queueIdValue == null) {
            return RemotingCodec.Response.error(RemotingCodec.RESPONSE_INVALID_PARAMETER,
                    "consumerGroup, topic and queueId are required for QUERY_CONSUMER_OFFSET");
        }
        String key = topic + "@" + queueIdValue;
        Long offset = consumerOffsets.getOrDefault(group, Map.of()).get(key);
        if (offset != null) {
            return RemotingCodec.Response.ok(Map.of("offset", String.valueOf(offset)), null);
        }
        if (RemotingCodec.extBool(request, "setZeroIfNotFound")) {
            return RemotingCodec.Response.ok(Map.of("offset", "0"), null);
        }
        return RemotingCodec.Response.error(RemotingCodec.RESPONSE_QUERY_NOT_FOUND,
                "query consumer offset not found, group=" + group + " topic=" + topic + " queueId=" + queueIdValue);
    }

    private RemotingCodec.Response updateConsumerOffset(RemotingCodec.Request request) {
        Map<String, String> ext = request.extFields();
        String group = RemotingCodec.mapString(ext, "consumerGroup");
        String topic = RemotingCodec.mapString(ext, "topic");
        Integer queueIdValue = RemotingCodec.mapInt(ext, "queueId");
        Long commitOffset = RemotingCodec.mapLong(ext, "commitOffset");
        if (group == null || topic == null || queueIdValue == null || commitOffset == null) {
            return RemotingCodec.Response.error(RemotingCodec.RESPONSE_INVALID_PARAMETER,
                    "consumerGroup, topic, queueId and commitOffset are required for UPDATE_CONSUMER_OFFSET");
        }
        consumerOffsets.computeIfAbsent(group, k -> new HashMap<>())
                .put(topic + "@" + queueIdValue, commitOffset);
        return RemotingCodec.Response.ok(Map.of(), null);
    }

    private RemotingCodec.Response maxOffset(RemotingCodec.Request request) {
        Map<String, String> ext = request.extFields();
        String topic = RemotingCodec.mapString(ext, "topic");
        Integer queueIdValue = RemotingCodec.mapInt(ext, "queueId");
        if (topic == null || queueIdValue == null) {
            return RemotingCodec.Response.error(RemotingCodec.RESPONSE_INVALID_PARAMETER,
                    "topic and queueId are required for GET_MAX_OFFSET");
        }
        long offset = maxOffsetLocked(topic, queueIdValue);
        return RemotingCodec.Response.ok(Map.of("offset", String.valueOf(offset)), null);
    }

    private RemotingCodec.Response minOffset(RemotingCodec.Request request) {
        return RemotingCodec.Response.ok(Map.of("offset", "0"), null);
    }

    private RemotingCodec.Response heartbeat(RemotingConnection connection, RemotingCodec.Request request) {
        long now = System.currentTimeMillis();
        byte[] body = request.body();
        if (body != null && body.length > 0) {
            try {
                JsonNode root = RemotingCodec.jsonTree(body);
                String clientId = RemotingCodec.text(root, "clientID");
                if (clientId == null || clientId.isBlank()) {
                    clientId = RemotingCodec.text(root, "clientId");
                }
                if (clientId != null && !clientId.isBlank()) {
                    JsonNode consumerDataSet = root.get("consumerDataSet");
                    if (consumerDataSet != null && consumerDataSet.isArray()) {
                        for (JsonNode consumerData : consumerDataSet) {
                            String group = RemotingCodec.text(consumerData, "groupName");
                            if (group != null && !group.isBlank()) {
                                registerConsumerLocked(group, clientId, now);
                            }
                        }
                    }
                }
            } catch (RuntimeException ignored) {
                // Malformed heartbeat bodies are accepted as a no-op (no consumers registered).
            }
        }
        Map<String, String> ext = new LinkedHashMap<>();
        ext.put("IS_SUPPORT_HEART_BEAT_V2", "false");
        ext.put("IS_SUB_CHANGE", "false");
        return RemotingCodec.Response.ok(ext, null);
    }

    private void registerConsumerLocked(String group, String clientId, long now) {
        consumers.computeIfAbsent(group, k -> new LinkedHashMap<>()).put(clientId, now);
        clientGroups.computeIfAbsent(clientId, k -> new LinkedHashSet<>()).add(group);
    }

    private RemotingCodec.Response unregisterClient(RemotingCodec.Request request) {
        Map<String, String> ext = request.extFields();
        String clientId = RemotingCodec.mapString(ext, "clientID", "clientId");
        String group = RemotingCodec.mapString(ext, "consumerGroup");
        if (clientId != null) {
            if (group != null) {
                removeConsumerLocked(group, clientId);
            } else {
                Set<String> groups = clientGroups.get(clientId);
                if (groups != null) {
                    for (String g : new ArrayList<>(groups)) {
                        removeConsumerLocked(g, clientId);
                    }
                }
            }
        }
        return RemotingCodec.Response.ok(Map.of(), null);
    }

    private void removeConsumerLocked(String group, String clientId) {
        Map<String, Long> groupConsumers = consumers.get(group);
        if (groupConsumers != null) {
            groupConsumers.remove(clientId);
            if (groupConsumers.isEmpty()) {
                consumers.remove(group);
            }
        }
        Set<String> groups = clientGroups.get(clientId);
        if (groups != null) {
            groups.remove(group);
            if (groups.isEmpty()) {
                clientGroups.remove(clientId);
            }
        }
    }

    private RemotingCodec.Response consumerList(RemotingCodec.Request request) {
        String group = RemotingCodec.ext(request, "consumerGroup");
        if (group == null || group.isBlank()) {
            return RemotingCodec.Response.error(RemotingCodec.RESPONSE_INVALID_PARAMETER,
                    "consumerGroup is required for GET_CONSUMER_LIST_BY_GROUP");
        }
        pruneStaleConsumersLocked(System.currentTimeMillis());
        Map<String, Long> groupConsumers = consumers.get(group);
        if (groupConsumers == null || groupConsumers.isEmpty()) {
            return RemotingCodec.Response.error(RemotingCodec.RESPONSE_SYSTEM_ERROR,
                    "no consumer for this group, " + group);
        }
        List<String> ids = new ArrayList<>(groupConsumers.keySet());
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("consumerIdList", ids);
        return RemotingCodec.Response.ok(Map.of(), RemotingCodec.jsonBytes(body));
    }

    private void pruneStaleConsumersLocked(long now) {
        long timeoutMs = Math.max(1, properties.getConsumerTimeoutSeconds()) * 1000L;
        for (String group : new ArrayList<>(consumers.keySet())) {
            Map<String, Long> groupConsumers = consumers.get(group);
            for (String clientId : new ArrayList<>(groupConsumers.keySet())) {
                Long last = groupConsumers.get(clientId);
                if (last == null || now - last > timeoutMs) {
                    removeConsumerLocked(group, clientId);
                }
            }
        }
    }

    // ------------------------------------------------------------------ topics/helpers

    private TopicQueues ensureTopicLocked(String topic) {
        return topics.computeIfAbsent(topic, k -> new TopicQueues(propertiesQueueNums()));
    }

    private static int valueOrZero(Integer value) {
        return value == null ? 0 : value;
    }

    synchronized Long committedOffset(String group, String topic, int queueId) {
        return consumerOffsets.getOrDefault(group, Map.of()).get(topic + "@" + queueId);
    }

    private static long valueOrZero(Long value) {
        return value == null ? 0L : value;
    }

    private static String propertyValue(String properties, String name) {
        if (properties == null || properties.isEmpty()) {
            return null;
        }
        for (String entry : properties.split(String.valueOf(PROPERTY_SEPARATOR))) {
            int idx = entry.indexOf(NAME_VALUE_SEPARATOR);
            if (idx > 0 && name.equals(entry.substring(0, idx))) {
                return entry.substring(idx + 1);
            }
        }
        return null;
    }

    private static InetSocketAddress localAddress(RemotingConnection connection) {
        if (connection != null && connection.channel().localAddress() instanceof InetSocketAddress addr) {
            return addr;
        }
        return null;
    }

    private static byte[] hostBytes(InetSocketAddress address, int fallbackPort) {
        byte[] bytes = new byte[8];
        if (address != null && address.getAddress() instanceof Inet4Address ipv4) {
            byte[] raw = ipv4.getAddress();
            System.arraycopy(raw, 0, bytes, 0, 4);
            int port = address.getPort() > 0 ? address.getPort() : fallbackPort;
            bytes[4] = (byte) (port >>> 24);
            bytes[5] = (byte) (port >>> 16);
            bytes[6] = (byte) (port >>> 8);
            bytes[7] = (byte) port;
        } else {
            bytes[0] = 127;
            bytes[3] = 1;
            int port = fallbackPort;
            bytes[4] = (byte) (port >>> 24);
            bytes[5] = (byte) (port >>> 16);
            bytes[6] = (byte) (port >>> 8);
            bytes[7] = (byte) port;
        }
        return bytes;
    }

    private static final class TopicQueues {
        final List<List<StoredMessage>> queues = new ArrayList<>();

        TopicQueues(int count) {
            for (int i = 0; i < count; i++) {
                queues.add(new ArrayList<>());
            }
        }
    }

    private static final class StoredMessage {
        String topic;
        byte[] body;
        int queueId;
        int flag;
        int sysFlag;
        long bornTimestamp;
        byte[] bornHost;
        long storeTimestamp;
        byte[] storeHost;
        int reconsumeTimes;
        String properties;
        long queueOffset;
        long commitLogOffset;

        byte[] encode() {
            byte[] topicBytes = topic.getBytes(StandardCharsets.UTF_8);
            byte[] propertyBytes = properties == null ? new byte[0] : properties.getBytes(StandardCharsets.UTF_8);
            byte[] payload = body == null ? new byte[0] : body;
            CRC32 crc32 = new CRC32();
            crc32.update(payload);
            int bodyCRC = (int) crc32.getValue();
            int storeSize = 4 + 4 + 4 + 4 + 4 + 8 + 8 + 4 + 8 + 8 + 8 + 8 + 4 + 8
                    + 4 + payload.length + 1 + topicBytes.length + 2 + propertyBytes.length;
            ByteBuffer buffer = ByteBuffer.allocate(storeSize);
            buffer.putInt(storeSize);
            buffer.putInt(MESSAGE_MAGIC_CODE);
            buffer.putInt(bodyCRC);
            buffer.putInt(queueId);
            buffer.putInt(flag);
            buffer.putLong(queueOffset);
            buffer.putLong(commitLogOffset);
            buffer.putInt(sysFlag);
            buffer.putLong(bornTimestamp);
            buffer.put(bornHost, 0, 8);
            buffer.putLong(storeTimestamp);
            buffer.put(storeHost, 0, 8);
            buffer.putInt(reconsumeTimes);
            buffer.putLong(0L);
            buffer.putInt(payload.length);
            buffer.put(payload);
            buffer.put((byte) topicBytes.length);
            buffer.put(topicBytes);
            buffer.putShort((short) propertyBytes.length);
            buffer.put(propertyBytes);
            return buffer.array();
        }
    }

    private static final class PullWaiter {
        final RemotingConnection connection;
        final int opaque;
        final int version;
        final String topic;
        final int queueId;
        final long offset;
        final int maxMsgNums;
        ScheduledFuture<?> timeoutFuture;
        boolean done;

        PullWaiter(RemotingConnection connection, int opaque, int version, String topic, int queueId,
                   long offset, int maxMsgNums) {
            this.connection = connection;
            this.opaque = opaque;
            this.version = version;
            this.topic = topic;
            this.queueId = queueId;
            this.offset = offset;
            this.maxMsgNums = maxMsgNums;
        }

        String queueKey() {
            return topic + "@" + queueId;
        }
    }

    private record Outbound(RemotingConnection connection, int opaque, int version,
                            RemotingCodec.Response response) {
        void send() {
            connection.sendResponse(opaque, version, response);
        }
    }
}
