package io.mwone.plugins.rocketmq;

import java.io.ByteArrayOutputStream;
import java.net.Inet4Address;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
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
    private static final char NAME_VALUE_SEPARATOR = 1;
    private static final char PROPERTY_SEPARATOR = 2;
    private static final String UNIQ_KEY = "UNIQ_KEY";
    private static final long LOCK_MAX_LIVE_MS = 60_000L;
    private static final long[] DELAY_LEVEL_MS = {
            1_000L, 5_000L, 10_000L, 30_000L,
            60_000L, 120_000L, 180_000L, 240_000L, 300_000L,
            360_000L, 420_000L, 480_000L, 540_000L, 600_000L,
            1_200_000L, 1_800_000L, 3_600_000L, 7_200_000L
    };

    private final RocketmqProperties properties;
    private final ScheduledExecutorService timer;
    private final Object lock = new Object();
    private final Map<String, TopicQueues> topics = new HashMap<>();
    private final Map<String, Map<String, Long>> consumerOffsets = new HashMap<>();
    private final Map<String, Map<String, Long>> consumers = new HashMap<>();
    private final Map<String, Set<String>> clientGroups = new HashMap<>();
    private final Map<String, List<PullWaiter>> pullWaiters = new HashMap<>();
    private final Map<String, Map<String, LockEntry>> queueLocks = new HashMap<>();
    private final Map<String, Integer> pendingByQueue = new HashMap<>();
    private final Map<String, FilterSpec> subscriptionFilters = new HashMap<>();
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
                return checkClientConfig(request);
            case 36: // CONSUMER_SEND_MSG_BACK
                return RemotingCodec.Response.error(RemotingCodec.RESPONSE_REQUEST_CODE_NOT_SUPPORTED,
                        "CONSUMER_SEND_MSG_BACK is not supported by mw-in-one broker");
            case 37: // END_TRANSACTION
                return RemotingCodec.Response.error(RemotingCodec.RESPONSE_REQUEST_CODE_NOT_SUPPORTED,
                        "END_TRANSACTION (transaction commit/rollback) is not supported by mw-in-one broker; "
                                + "transaction messages are rejected at send time");
            case 39: // CHECK_TRANSACTION_STATE
                return RemotingCodec.Response.error(RemotingCodec.RESPONSE_REQUEST_CODE_NOT_SUPPORTED,
                        "CHECK_TRANSACTION_STATE (transaction state check) is not supported by mw-in-one broker; "
                                + "transaction messages are rejected at send time");
            case 41: // LOCK_BATCH_MQ
                return lockBatch(request);
            case 42: // UNLOCK_BATCH_MQ
                return unlockBatch(request);
            case 320: // SEND_BATCH_MESSAGE
                return RemotingCodec.Response.error(RemotingCodec.RESPONSE_REQUEST_CODE_NOT_SUPPORTED,
                        "batch messages are not supported by mw-in-one broker");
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
        if (isTransactionMessage(sysFlag, props)) {
            return RemotingCodec.Response.error(RemotingCodec.RESPONSE_REQUEST_CODE_NOT_SUPPORTED,
                    "transaction messages are not supported by mw-in-one broker (half message / transaction "
                            + "commit-rollback are rejected)");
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
        long now = System.currentTimeMillis();
        long delayMs;
        try {
            delayMs = resolveDelayMs(props, now);
        } catch (IllegalArgumentException e) {
            return RemotingCodec.Response.error(RemotingCodec.RESPONSE_INVALID_PARAMETER, e.getMessage());
        }
        String queueKey = queueKey(topic, queueId);
        int pending = pendingByQueue.getOrDefault(queueKey, 0);
        int maxPerQueue = Math.max(1, properties.getMaxMessagesPerQueue());
        if ((long) queue.size() + pending >= maxPerQueue) {
            return RemotingCodec.Response.error(RemotingCodec.RESPONSE_SYSTEM_BUSY,
                    "topic queue is full (sim.plugins.rocketmq-remoting.max-messages-per-queue="
                            + properties.getMaxMessagesPerQueue() + ")");
        }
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
        message.msgId = msgId;
        message.epoch = tq.epochs.get(queueId);

        Map<String, String> responseExt = new LinkedHashMap<>();
        responseExt.put("msgId", msgId);
        responseExt.put("queueId", String.valueOf(queueId));
        if (delayMs > 0) {
            long approximateOffset = queue.size() + pending;
            message.queueOffset = approximateOffset;
            message.commitLogOffset = commitLogOffset++;
            pendingByQueue.merge(queueKey, 1, Integer::sum);
            timer.schedule(() -> deliverDelayed(queueKey, topic, queueId, message), delayMs, TimeUnit.MILLISECONDS);
            responseExt.put("queueOffset", String.valueOf(approximateOffset));
            return RemotingCodec.Response.ok(responseExt, null);
        }
        long queueOffset = queue.size();
        message.queueOffset = queueOffset;
        message.commitLogOffset = commitLogOffset++;
        queue.add(message);
        responseExt.put("queueOffset", String.valueOf(queueOffset));

        wakeWaitersLocked(topic, queueId, outbound);
        return RemotingCodec.Response.ok(responseExt, null);
    }

    private static boolean isTransactionMessage(int sysFlag, String properties) {
        if ((sysFlag & 12) != 0) {
            return true;
        }
        return Boolean.parseBoolean(propertyValue(properties, "TRAN_MSG"));
    }

    private static long resolveDelayMs(String properties, long now) {
        String levelValue = propertyValue(properties, "DELAY");
        if (levelValue != null && !levelValue.isBlank()) {
            int level;
            try {
                level = Integer.parseInt(levelValue.trim());
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("invalid delay level: " + levelValue);
            }
            if (level < 1 || level > DELAY_LEVEL_MS.length) {
                throw new IllegalArgumentException("delay level must be in 1.." + DELAY_LEVEL_MS.length
                        + ": " + levelValue);
            }
            return DELAY_LEVEL_MS[level - 1];
        }
        String delayMs = propertyValue(properties, "TIMER_DELAY_MS");
        if (delayMs != null && !delayMs.isBlank()) {
            return parseDelayMillis(delayMs, "TIMER_DELAY_MS");
        }
        String delaySec = propertyValue(properties, "TIMER_DELAY_SEC");
        if (delaySec != null && !delaySec.isBlank()) {
            long seconds = parseDelayMillis(delaySec, "TIMER_DELAY_SEC");
            if (seconds > Long.MAX_VALUE / 1000L) {
                throw new IllegalArgumentException("TIMER_DELAY_SEC is too large: " + delaySec);
            }
            return seconds * 1000L;
        }
        String deliverAt = propertyValue(properties, "TIMER_DELIVER_MS");
        if (deliverAt != null && !deliverAt.isBlank()) {
            long timestamp = parseDelayMillis(deliverAt, "TIMER_DELIVER_MS");
            return Math.max(0L, timestamp - now);
        }
        return 0L;
    }

    private static long parseDelayMillis(String value, String field) {
        try {
            long parsed = Long.parseLong(value.trim());
            if (parsed < 0) {
                throw new IllegalArgumentException(field + " must not be negative: " + value);
            }
            return parsed;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(field + " is not a valid number: " + value);
        }
    }

    private void deliverDelayed(String queueKey, String topic, int queueId, StoredMessage message) {
        List<Outbound> outbound = new ArrayList<>();
        synchronized (lock) {
            TopicQueues tq = ensureTopicLocked(topic);
            List<StoredMessage> queue = tq.queues.get(queueId);
            if (message.epoch != tq.epochs.get(queueId)) {
                // The queue was cleared after this delayed message was scheduled; clearQueue already
                // reset the pending counter for this queue.
                return;
            }
            int maxPerQueue = Math.max(1, properties.getMaxMessagesPerQueue());
            if (queue.size() >= maxPerQueue) {
                timer.schedule(() -> deliverDelayed(queueKey, topic, queueId, message),
                        100L, TimeUnit.MILLISECONDS);
                return;
            }
            Integer pending = pendingByQueue.get(queueKey);
            if (pending != null) {
                if (pending <= 1) {
                    pendingByQueue.remove(queueKey);
                } else {
                    pendingByQueue.put(queueKey, pending - 1);
                }
            }
            message.queueOffset = queue.size();
            queue.add(message);
            wakeWaitersLocked(topic, queueId, outbound);
        }
        for (Outbound o : outbound) {
            o.send();
        }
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
        Sql92Filter filter = null;
        String expressionType = RemotingCodec.ext(request, "expressionType");
        String subscription = RemotingCodec.ext(request, "subscription");
        if (expressionType != null && !expressionType.isBlank() && !"TAG".equalsIgnoreCase(expressionType)) {
            if (!"SQL92".equalsIgnoreCase(expressionType)) {
                return RemotingCodec.Response.error(RemotingCodec.RESPONSE_INVALID_PARAMETER,
                        "unsupported pull expressionType '" + expressionType + "'; supported: TAG, SQL92");
            }
            if (subscription == null || subscription.isBlank()) {
                String group = RemotingCodec.ext(request, "consumerGroup");
                FilterSpec spec = group == null ? null : subscriptionFilters.get(group + "@" + topic);
                if (spec != null && "SQL92".equalsIgnoreCase(spec.expressionType())) {
                    subscription = spec.expression();
                }
            }
            if (subscription == null || subscription.isBlank()) {
                return RemotingCodec.Response.error(RemotingCodec.RESPONSE_INVALID_PARAMETER,
                        "SQL92 pull requires a non-empty subscription expression");
            }
            try {
                filter = Sql92Filter.compile(subscription);
            } catch (IllegalArgumentException e) {
                return RemotingCodec.Response.error(RemotingCodec.RESPONSE_INVALID_PARAMETER,
                        "invalid SQL92 subscription: " + e.getMessage());
            }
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
            PullScan scan = scanMessages(queue, (int) offset, maxMsgNums, filter);
            if (!scan.messages().isEmpty()) {
                return RemotingCodec.Response.ok(pullExt(scan.nextOffset(), 0, maxOffset),
                        encodeMessages(scan.messages()));
            }
            // SQL92 subscription matched nothing in the scanned range; long-poll from the end.
            offset = scan.nextOffset();
        }
        long holdMs = Math.min(Math.max(0, suspendTimeout), Math.max(0, properties.getMaxPullHoldMs()));
        if (holdMs <= 0) {
            return RemotingCodec.Response.error(RemotingCodec.RESPONSE_PULL_NOT_FOUND,
                    "no matched message", pullExt(maxOffset, 0, maxOffset));
        }
        PullWaiter waiter = new PullWaiter(connection, request.opaque(), request.version(), topic, queueId,
                offset, maxMsgNums, filter);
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
            PullScan scan = scanMessages(queue, (int) waiter.offset, waiter.maxMsgNums, waiter.filter);
            waiter.offset = scan.nextOffset();
            if (scan.messages().isEmpty()) {
                continue;
            }
            waiter.done = true;
            waiters.remove(waiter);
            if (waiter.timeoutFuture != null) {
                waiter.timeoutFuture.cancel(false);
            }
            RemotingCodec.Response response = RemotingCodec.Response.ok(
                    pullExt(scan.nextOffset(), 0, maxOffset), encodeMessages(scan.messages()));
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

    private PullScan scanMessages(List<StoredMessage> queue, int start, int maxMsgNums, Sql92Filter filter) {
        List<StoredMessage> selected = new ArrayList<>();
        int index = start;
        while (index < queue.size() && selected.size() < maxMsgNums) {
            StoredMessage message = queue.get(index++);
            if (filter == null || filter.matches(message.properties)) {
                selected.add(message);
            }
        }
        return new PullScan(selected, index);
    }

    private byte[] encodeMessages(List<StoredMessage> messages) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (StoredMessage message : messages) {
            byte[] encoded = message.encode();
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
                                JsonNode subscriptions = consumerData.get("subscriptionDataSet");
                                if (subscriptions != null && subscriptions.isArray()) {
                                    for (JsonNode subscription : subscriptions) {
                                        registerSubscriptionLocked(group, subscription);
                                    }
                                }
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
        Map<String, LockEntry> groupLocks = queueLocks.get(group);
        if (groupLocks != null) {
            groupLocks.entrySet().removeIf(entry -> clientId.equals(entry.getValue().clientId));
            if (groupLocks.isEmpty()) {
                queueLocks.remove(group);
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

    private RemotingCodec.Response checkClientConfig(RemotingCodec.Request request) {
        JsonNode root;
        try {
            root = RemotingCodec.jsonTree(request.body());
        } catch (IllegalArgumentException e) {
            return RemotingCodec.Response.error(RemotingCodec.RESPONSE_INVALID_PARAMETER,
                    "invalid CHECK_CLIENT_CONFIG body: " + e.getMessage());
        }
        if (root == null || !root.isObject()) {
            return RemotingCodec.Response.error(RemotingCodec.RESPONSE_INVALID_PARAMETER,
                    "CHECK_CLIENT_CONFIG body must be a JSON object");
        }
        String group = RemotingCodec.text(root, "group");
        JsonNode subscription = root.get("subscriptionData");
        if (subscription == null || !subscription.isObject()) {
            return RemotingCodec.Response.ok(Map.of(), null);
        }
        String expressionType = RemotingCodec.text(subscription, "expressionType");
        String expression = RemotingCodec.text(subscription, "subString");
        String topic = RemotingCodec.text(subscription, "topic");
        if (expressionType != null && !expressionType.isBlank() && !"TAG".equalsIgnoreCase(expressionType)) {
            if (!"SQL92".equalsIgnoreCase(expressionType)) {
                return RemotingCodec.Response.error(RemotingCodec.RESPONSE_INVALID_PARAMETER,
                        "unsupported filter expressionType '" + expressionType + "'; supported: TAG, SQL92");
            }
            try {
                Sql92Filter.compile(expression);
            } catch (IllegalArgumentException e) {
                return RemotingCodec.Response.error(RemotingCodec.RESPONSE_SUBSCRIPTION_PARSE_FAILED,
                        "invalid SQL92 subscription: " + e.getMessage());
            }
        }
        if (group != null && !group.isBlank() && topic != null && !topic.isBlank()) {
            registerSubscriptionLocked(group, subscription);
        }
        return RemotingCodec.Response.ok(Map.of(), null);
    }

    private void registerSubscriptionLocked(String group, JsonNode subscription) {
        String topic = RemotingCodec.text(subscription, "topic");
        if (topic == null || topic.isBlank()) {
            return;
        }
        String expressionType = RemotingCodec.text(subscription, "expressionType");
        String expression = RemotingCodec.text(subscription, "subString");
        String key = group + "@" + topic;
        if (expressionType == null || expressionType.isBlank() || "TAG".equalsIgnoreCase(expressionType)) {
            subscriptionFilters.remove(key);
            return;
        }
        subscriptionFilters.put(key, new FilterSpec(expressionType, expression == null ? "" : expression));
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

    // ------------------------------------------------------------------ ordered-consumer queue locks

    private RemotingCodec.Response lockBatch(RemotingCodec.Request request) {
        JsonNode root;
        try {
            root = RemotingCodec.jsonTree(request.body());
        } catch (IllegalArgumentException e) {
            return RemotingCodec.Response.error(RemotingCodec.RESPONSE_INVALID_PARAMETER,
                    "invalid LOCK_BATCH_MQ body: " + e.getMessage());
        }
        if (root == null || !root.isObject()) {
            return RemotingCodec.Response.error(RemotingCodec.RESPONSE_INVALID_PARAMETER,
                    "LOCK_BATCH_MQ body must be a JSON object");
        }
        String group = RemotingCodec.text(root, "consumerGroup");
        String clientId = RemotingCodec.text(root, "clientId");
        JsonNode mqSet = root.get("mqSet");
        if (group == null || group.isBlank() || clientId == null || clientId.isBlank()
                || mqSet == null || !mqSet.isArray()) {
            return RemotingCodec.Response.error(RemotingCodec.RESPONSE_INVALID_PARAMETER,
                    "LOCK_BATCH_MQ requires consumerGroup, clientId and mqSet");
        }
        long now = System.currentTimeMillis();
        Map<String, LockEntry> locks = queueLocks.computeIfAbsent(group, k -> new HashMap<>());
        List<Map<String, Object>> lockedMqs = new ArrayList<>();
        for (JsonNode mq : mqSet) {
            String topic = RemotingCodec.text(mq, "topic");
            Integer queueId = jsonInt(mq, "queueId");
            if (topic == null || topic.isBlank() || queueId == null) {
                return RemotingCodec.Response.error(RemotingCodec.RESPONSE_INVALID_PARAMETER,
                        "LOCK_BATCH_MQ mqSet entries require topic and queueId");
            }
            String key = queueKey(topic, queueId);
            LockEntry existing = locks.get(key);
            if (existing == null || clientId.equals(existing.clientId)
                    || now - existing.lastUpdate > LOCK_MAX_LIVE_MS) {
                locks.put(key, new LockEntry(clientId, now));
                Map<String, Object> locked = new LinkedHashMap<>();
                locked.put("topic", topic);
                String brokerName = RemotingCodec.text(mq, "brokerName");
                locked.put("brokerName", brokerName == null || brokerName.isBlank()
                        ? properties.getBrokerName() : brokerName);
                locked.put("queueId", queueId);
                lockedMqs.add(locked);
            }
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("lockOKMQSet", lockedMqs);
        return RemotingCodec.Response.ok(Map.of(), RemotingCodec.jsonBytes(body));
    }

    private RemotingCodec.Response unlockBatch(RemotingCodec.Request request) {
        JsonNode root;
        try {
            root = RemotingCodec.jsonTree(request.body());
        } catch (IllegalArgumentException e) {
            return RemotingCodec.Response.error(RemotingCodec.RESPONSE_INVALID_PARAMETER,
                    "invalid UNLOCK_BATCH_MQ body: " + e.getMessage());
        }
        if (root == null || !root.isObject()) {
            return RemotingCodec.Response.error(RemotingCodec.RESPONSE_INVALID_PARAMETER,
                    "UNLOCK_BATCH_MQ body must be a JSON object");
        }
        String group = RemotingCodec.text(root, "consumerGroup");
        String clientId = RemotingCodec.text(root, "clientId");
        JsonNode mqSet = root.get("mqSet");
        if (group == null || group.isBlank() || clientId == null || clientId.isBlank()
                || mqSet == null || !mqSet.isArray()) {
            return RemotingCodec.Response.error(RemotingCodec.RESPONSE_INVALID_PARAMETER,
                    "UNLOCK_BATCH_MQ requires consumerGroup, clientId and mqSet");
        }
        Map<String, LockEntry> locks = queueLocks.get(group);
        if (locks != null) {
            for (JsonNode mq : mqSet) {
                String topic = RemotingCodec.text(mq, "topic");
                Integer queueId = jsonInt(mq, "queueId");
                if (topic == null || topic.isBlank() || queueId == null) {
                    continue;
                }
                String key = queueKey(topic, queueId);
                LockEntry existing = locks.get(key);
                if (existing != null && clientId.equals(existing.clientId)) {
                    locks.remove(key);
                }
            }
            if (locks.isEmpty()) {
                queueLocks.remove(group);
            }
        }
        return RemotingCodec.Response.ok(Map.of(), null);
    }

    private static Integer jsonInt(JsonNode node, String field) {
        JsonNode value = node == null ? null : node.get(field);
        if (value == null || value.isNull()) {
            return null;
        }
        if (value.isNumber()) {
            return value.asInt();
        }
        try {
            return Integer.parseInt(value.asString().trim());
        } catch (RuntimeException e) {
            return null;
        }
    }

    private static String queueKey(String topic, int queueId) {
        return topic + "@" + queueId;
    }

    // ------------------------------------------------------------------ topics/helpers

    record QueueSummary(int queueId, int messageCount, int pendingDelayed) {
    }

    record TopicSummary(String topic, int queueNums, int messageCount, List<QueueSummary> queues) {
    }

    record MessageSummary(String topic, int queueId, long queueOffset, long commitLogOffset, String msgId,
                          String tags, String keys, Map<String, String> properties, long bornTimestamp,
                          long storeTimestamp, int reconsumeTimes, int bodySize, String body, String bodyBase64) {
    }

    record DeleteMessagesResult(String topic, Integer queueId, int deleted, int clearedOffsets) {
    }

    synchronized List<TopicSummary> listTopics() {
        List<String> names = new ArrayList<>(topics.keySet());
        names.sort(Comparator.naturalOrder());
        List<TopicSummary> result = new ArrayList<>();
        for (String topic : names) {
            TopicQueues tq = topics.get(topic);
            int total = 0;
            List<QueueSummary> queues = new ArrayList<>();
            for (int i = 0; i < tq.queues.size(); i++) {
                int count = tq.queues.get(i).size();
                total += count;
                queues.add(new QueueSummary(i, count,
                        pendingByQueue.getOrDefault(queueKey(topic, i), 0)));
            }
            result.add(new TopicSummary(topic, tq.queues.size(), total, List.copyOf(queues)));
        }
        return result;
    }

    synchronized List<MessageSummary> listMessages(String topic, Integer queueId, int limit) {
        if (topic == null || topic.isBlank()) {
            throw new IllegalArgumentException("topic is required");
        }
        int queueNums = propertiesQueueNums();
        if (queueId != null && (queueId < 0 || queueId >= queueNums)) {
            throw new IllegalArgumentException("queueId " + queueId + " is out of range [0, " + (queueNums - 1) + "]");
        }
        if (limit <= 0) {
            return List.of();
        }
        int max = Math.min(limit, 1000);
        TopicQueues tq = topics.get(topic.trim());
        if (tq == null) {
            return List.of();
        }
        List<MessageSummary> result = new ArrayList<>();
        int firstQueue = queueId == null ? 0 : queueId;
        int lastQueue = queueId == null ? tq.queues.size() - 1 : queueId;
        for (int q = firstQueue; q <= lastQueue && result.size() < max; q++) {
            List<StoredMessage> queue = tq.queues.get(q);
            for (StoredMessage message : queue) {
                if (result.size() >= max) {
                    break;
                }
                result.add(toSummary(message));
            }
        }
        return result;
    }

    private static MessageSummary toSummary(StoredMessage message) {
        byte[] body = message.body == null ? new byte[0] : message.body;
        Map<String, String> properties = decodeProperties(message.properties);
        String tags = properties.get("TAGS");
        String keys = properties.get("KEYS");
        return new MessageSummary(message.topic, message.queueId, message.queueOffset,
                message.commitLogOffset, message.msgId, tags, keys, properties,
                message.bornTimestamp, message.storeTimestamp, message.reconsumeTimes,
                body.length, new String(body, StandardCharsets.UTF_8),
                Base64.getEncoder().encodeToString(body));
    }

    private static Map<String, String> decodeProperties(String raw) {
        Map<String, String> result = new LinkedHashMap<>();
        if (raw == null || raw.isEmpty()) {
            return result;
        }
        for (String entry : raw.split(String.valueOf(PROPERTY_SEPARATOR))) {
            int idx = entry.indexOf(NAME_VALUE_SEPARATOR);
            if (idx > 0) {
                result.put(entry.substring(0, idx), entry.substring(idx + 1));
            }
        }
        return result;
    }

    DeleteMessagesResult deleteMessages(String topic, Integer queueId) {
        if (topic == null || topic.isBlank()) {
            throw new IllegalArgumentException("topic is required");
        }
        String normalizedTopic = topic.trim();
        int queueNums = propertiesQueueNums();
        if (queueId != null && (queueId < 0 || queueId >= queueNums)) {
            throw new IllegalArgumentException("queueId " + queueId + " is out of range [0, " + (queueNums - 1) + "]");
        }
        List<Outbound> outbound = new ArrayList<>();
        DeleteMessagesResult result;
        synchronized (lock) {
            TopicQueues tq = topics.get(normalizedTopic);
            if (tq == null) {
                result = new DeleteMessagesResult(normalizedTopic, queueId, 0, 0);
            } else {
                int deleted = 0;
                int firstQueue = queueId == null ? 0 : queueId;
                int lastQueue = queueId == null ? tq.queues.size() - 1 : queueId;
                for (int q = firstQueue; q <= lastQueue; q++) {
                    List<StoredMessage> queue = tq.queues.get(q);
                    deleted += queue.size();
                    queue.clear();
                    tq.epochs.set(q, tq.epochs.get(q) + 1);
                    String qKey = queueKey(normalizedTopic, q);
                    pendingByQueue.remove(qKey);
                    List<PullWaiter> waiters = pullWaiters.remove(qKey);
                    if (waiters != null) {
                        for (PullWaiter waiter : waiters) {
                            if (waiter.done) {
                                continue;
                            }
                            waiter.done = true;
                            if (waiter.timeoutFuture != null) {
                                waiter.timeoutFuture.cancel(false);
                            }
                            outbound.add(new Outbound(waiter.connection, waiter.opaque, waiter.version,
                                    RemotingCodec.Response.error(RemotingCodec.RESPONSE_PULL_NOT_FOUND,
                                            "messages cleared by management API", pullExt(0, 0, 0))));
                        }
                    }
                }
                int clearedOffsets = 0;
                for (Map<String, Long> offsets : consumerOffsets.values()) {
                    if (queueId == null) {
                        java.util.Iterator<Map.Entry<String, Long>> iterator = offsets.entrySet().iterator();
                        while (iterator.hasNext()) {
                            if (iterator.next().getKey().startsWith(normalizedTopic + "@")) {
                                iterator.remove();
                                clearedOffsets++;
                            }
                        }
                    } else if (offsets.remove(normalizedTopic + "@" + queueId) != null) {
                        clearedOffsets++;
                    }
                }
                consumerOffsets.entrySet().removeIf(entry -> entry.getValue().isEmpty());
                result = new DeleteMessagesResult(normalizedTopic, queueId, deleted, clearedOffsets);
            }
        }
        for (Outbound o : outbound) {
            o.send();
        }
        return result;
    }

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
        final List<Long> epochs = new ArrayList<>();

        TopicQueues(int count) {
            for (int i = 0; i < count; i++) {
                queues.add(new ArrayList<>());
                epochs.add(0L);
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
        String msgId;
        long epoch;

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
        long offset;
        final int maxMsgNums;
        final Sql92Filter filter;
        ScheduledFuture<?> timeoutFuture;
        boolean done;

        PullWaiter(RemotingConnection connection, int opaque, int version, String topic, int queueId,
                   long offset, int maxMsgNums, Sql92Filter filter) {
            this.connection = connection;
            this.opaque = opaque;
            this.version = version;
            this.topic = topic;
            this.queueId = queueId;
            this.offset = offset;
            this.maxMsgNums = maxMsgNums;
            this.filter = filter;
        }

        String queueKey() {
            return topic + "@" + queueId;
        }
    }

    private record PullScan(List<StoredMessage> messages, int nextOffset) {
    }

    private static final class LockEntry {
        final String clientId;
        final long lastUpdate;

        LockEntry(String clientId, long lastUpdate) {
            this.clientId = clientId;
            this.lastUpdate = lastUpdate;
        }
    }

    private record FilterSpec(String expressionType, String expression) {
    }

    private record Outbound(RemotingConnection connection, int opaque, int version,
                            RemotingCodec.Response response) {
        void send() {
            connection.sendResponse(opaque, version, response);
        }
    }
}
