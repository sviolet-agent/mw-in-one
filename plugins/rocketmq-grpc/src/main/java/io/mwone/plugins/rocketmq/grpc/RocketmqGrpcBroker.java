package io.mwone.plugins.rocketmq.grpc;

import apache.rocketmq.v2.Code;
import apache.rocketmq.v2.MessageType;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Predicate;

/**
 * In-memory state for the gRPC simulator: auto-created topics with per-queue message lists
 * and per-consumer-group POP visibility / acknowledgement state.
 *
 * <p>All mutable state is guarded by {@link #lock}; waiting receivers release the lock while
 * parked and are woken when a message is appended.
 */
final class RocketmqGrpcBroker {

    private final RocketmqGrpcProperties properties;
    private final Object lock = new Object();
    private final Map<String, TopicState> topics = new LinkedHashMap<>();
    private final Map<String, Map<String, GroupMessageState>> groupStates = new HashMap<>();
    private final AtomicLong sequence = new AtomicLong();

    RocketmqGrpcBroker(RocketmqGrpcProperties properties) {
        this.properties = properties;
    }

    private int queueNums() {
        return Math.max(1, properties.getQueueNums());
    }

    private long invisibleDurationMs() {
        return Math.max(1L, properties.getInvisibleDurationMs());
    }

    /**
     * Appends one validated message. The caller fills all content fields; the broker assigns
     * message id (if blank), store timestamp, and queue offset atomically.
     */
    AppendResult append(StoredMessage message) {
        synchronized (lock) {
            TopicState topic = ensureTopicLocked(message.topic);
            if (message.queueId < 0 || message.queueId >= topic.queues.size()) {
                return AppendResult.error(Code.BAD_REQUEST,
                        "queue_id " + message.queueId + " is out of range [0, "
                                + (topic.queues.size() - 1) + "]");
            }
            List<StoredMessage> queue = topic.queues.get(message.queueId);
            int cap = Math.max(1, properties.getMaxMessagesPerQueue());
            if (queue.size() >= cap) {
                return AppendResult.error(Code.TOO_MANY_REQUESTS,
                        "topic queue is full (max-messages-per-queue=" + cap + ")");
            }
            long now = System.currentTimeMillis();
            if (message.messageId == null || message.messageId.isBlank()) {
                message.messageId = String.format("%016X%016X", now, sequence.incrementAndGet());
            }
            message.storeTimestamp = now;
            message.queueOffset = queue.size();
            queue.add(message);
            lock.notifyAll();
            return AppendResult.ok(message);
        }
    }

    /**
     * Receives up to {@code batchSize} visible messages for {@code group}, waiting up to
     * {@code holdMs} for a message to appear. Selected messages are leased (invisible) for
     * {@code invisibleMs}.
     */
    List<ReceivedMessage> receive(String topic, int requestedQueueId, String group, int batchSize,
            long invisibleMs, Predicate<StoredMessage> filter, long holdMs) {
        int effectiveBatch = Math.max(1, Math.min(256, batchSize));
        long leaseMs = Math.max(1L, invisibleMs);
        long deadline = System.currentTimeMillis() + Math.max(0L, holdMs);
        synchronized (lock) {
            TopicState topicState = ensureTopicLocked(topic);
            while (true) {
                long now = System.currentTimeMillis();
                List<ReceivedMessage> found = selectLocked(topicState, requestedQueueId, group,
                        effectiveBatch, leaseMs, filter, now);
                if (!found.isEmpty()) {
                    return found;
                }
                long remaining = deadline - now;
                if (remaining <= 0) {
                    return List.of();
                }
                try {
                    // Short waits also pick up delayed messages once their delivery timestamp arrives.
                    lock.wait(Math.min(remaining, 50L));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return List.of();
                }
            }
        }
    }

    private List<ReceivedMessage> selectLocked(TopicState topicState, int requestedQueueId, String group,
            int batchSize, long leaseMs, Predicate<StoredMessage> filter, long now) {
        Map<String, GroupMessageState> states = groupStates.computeIfAbsent(group, k -> new HashMap<>());
        List<ReceivedMessage> result = new ArrayList<>();
        if (requestedQueueId >= 0) {
            if (requestedQueueId >= topicState.queues.size()) {
                return result;
            }
            collectQueueLocked(topicState.queues.get(requestedQueueId), topicState.topic, group, states,
                    batchSize, leaseMs, filter, now, result);
            return result;
        }
        for (List<StoredMessage> queue : topicState.queues) {
            collectQueueLocked(queue, topicState.topic, group, states, batchSize, leaseMs, filter, now, result);
            if (result.size() >= batchSize) {
                break;
            }
        }
        return result;
    }

    private void collectQueueLocked(List<StoredMessage> queue, String topic, String group,
            Map<String, GroupMessageState> states, int batchSize, long leaseMs,
            Predicate<StoredMessage> filter, long now, List<ReceivedMessage> result) {
        for (StoredMessage message : queue) {
            if (result.size() >= batchSize) {
                return;
            }
            if (message.deliveryTimestamp > 0 && message.deliveryTimestamp > now) {
                continue;
            }
            String stateKey = stateKey(topic, message.messageId);
            GroupMessageState state = states.computeIfAbsent(stateKey, k -> new GroupMessageState());
            if (state.acked || state.invisibleUntil > now) {
                continue;
            }
            if (!filter.test(message)) {
                continue;
            }
            state.deliveryAttempt++;
            state.invisibleUntil = now + leaseMs;
            state.receiptHandle = newReceiptHandle(group, message, state.deliveryAttempt, now);
            result.add(new ReceivedMessage(message, state.deliveryAttempt, state.receiptHandle));
        }
    }

    AckOutcome ack(String group, String topic, String messageId, String receiptHandle) {
        synchronized (lock) {
            GroupMessageState state = stateLocked(group, topic, messageId);
            if (state == null || messageMissingLocked(topic, messageId)) {
                return AckOutcome.invalid("message not found or not delivered for group " + group);
            }
            if (state.acked) {
                return AckOutcome.ok();
            }
            if (state.receiptHandle == null || receiptHandle == null
                    || !state.receiptHandle.equals(receiptHandle)) {
                return AckOutcome.invalid("receipt handle does not match the current delivery");
            }
            state.acked = true;
            state.invisibleUntil = 0L;
            return AckOutcome.ok();
        }
    }

    ChangeInvisibleOutcome changeInvisible(String group, String topic, String messageId,
            String receiptHandle, long newInvisibleDeltaMs) {
        synchronized (lock) {
            GroupMessageState state = stateLocked(group, topic, messageId);
            if (state == null || messageMissingLocked(topic, messageId)) {
                return ChangeInvisibleOutcome.invalid("message not found or not delivered for group " + group);
            }
            if (state.acked) {
                return ChangeInvisibleOutcome.invalid("message has already been acknowledged");
            }
            if (state.receiptHandle == null || receiptHandle == null
                    || !state.receiptHandle.equals(receiptHandle)) {
                return ChangeInvisibleOutcome.invalid("receipt handle does not match the current delivery");
            }
            long now = System.currentTimeMillis();
            state.invisibleUntil = now + Math.max(1L, newInvisibleDeltaMs);
            state.receiptHandle = group + ":" + messageId + ":" + state.deliveryAttempt + ":"
                    + sequence.incrementAndGet();
            return ChangeInvisibleOutcome.ok(state.receiptHandle);
        }
    }

    private GroupMessageState stateLocked(String group, String topic, String messageId) {
        Map<String, GroupMessageState> states = groupStates.get(group);
        if (states == null) {
            return null;
        }
        return states.get(stateKey(topic, messageId));
    }

    private boolean messageMissingLocked(String topic, String messageId) {
        TopicState topicState = topics.get(topic);
        if (topicState == null) {
            return true;
        }
        for (List<StoredMessage> queue : topicState.queues) {
            for (StoredMessage message : queue) {
                if (message.messageId.equals(messageId)) {
                    return false;
                }
            }
        }
        return true;
    }

    private TopicState ensureTopicLocked(String topic) {
        return topics.computeIfAbsent(topic, k -> new TopicState(topic, queueNums()));
    }

    private static String stateKey(String topic, String messageId) {
        return topic + '\u0000' + messageId;
    }

    private static String newReceiptHandle(String group, StoredMessage message, int attempt, long now) {
        return "mw-" + group + "-" + message.messageId + "-" + attempt + "-" + now;
    }

    /** Queue snapshot used by receive; immutable content fields are shared. */
    static final class StoredMessage {
        String topic;
        String resourceNamespace = "";
        int queueId;
        long queueOffset;
        String messageId;
        byte[] body = new byte[0];
        String tag;
        List<String> keys = new ArrayList<>();
        Map<String, String> userProperties = new LinkedHashMap<>();
        String bornHost = "";
        long bornTimestamp;
        long storeTimestamp;
        String storeHost = "";
        long deliveryTimestamp;
        MessageType messageType = MessageType.NORMAL;
        boolean hasPriority;
        int priority;
    }

    record ReceivedMessage(StoredMessage message, int deliveryAttempt, String receiptHandle) {
    }

    record AppendResult(boolean ok, Code code, String message, StoredMessage stored) {
        static AppendResult ok(StoredMessage stored) {
            return new AppendResult(true, Code.OK, Code.OK.name(), stored);
        }

        static AppendResult error(Code code, String message) {
            return new AppendResult(false, code, message, null);
        }
    }

    record AckOutcome(boolean success, String message) {
        static AckOutcome ok() {
            return new AckOutcome(true, Code.OK.name());
        }

        static AckOutcome invalid(String message) {
            return new AckOutcome(false, message);
        }
    }

    record ChangeInvisibleOutcome(boolean ok, String message, String receiptHandle) {
        static ChangeInvisibleOutcome ok(String receiptHandle) {
            return new ChangeInvisibleOutcome(true, Code.OK.name(), receiptHandle);
        }

        static ChangeInvisibleOutcome invalid(String message) {
            return new ChangeInvisibleOutcome(false, message, "");
        }
    }

    private static final class TopicState {
        final String topic;
        final List<List<StoredMessage>> queues = new ArrayList<>();

        TopicState(String topic, int queueNums) {
            this.topic = topic;
            for (int i = 0; i < queueNums; i++) {
                queues.add(new ArrayList<>());
            }
        }
    }

    private static final class GroupMessageState {
        boolean acked;
        long invisibleUntil;
        int deliveryAttempt;
        String receiptHandle;
    }
}
