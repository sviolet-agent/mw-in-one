package io.mwone.plugins.rocketmq.grpc;

import apache.rocketmq.v2.AckMessageEntry;
import apache.rocketmq.v2.AckMessageRequest;
import apache.rocketmq.v2.AckMessageResponse;
import apache.rocketmq.v2.AckMessageResultEntry;
import apache.rocketmq.v2.Address;
import apache.rocketmq.v2.AddressScheme;
import apache.rocketmq.v2.Assignment;
import apache.rocketmq.v2.Broker;
import apache.rocketmq.v2.ChangeInvisibleDurationRequest;
import apache.rocketmq.v2.ChangeInvisibleDurationResponse;
import apache.rocketmq.v2.Code;
import apache.rocketmq.v2.Digest;
import apache.rocketmq.v2.DigestType;
import apache.rocketmq.v2.Encoding;
import apache.rocketmq.v2.EndTransactionRequest;
import apache.rocketmq.v2.EndTransactionResponse;
import apache.rocketmq.v2.Endpoints;
import apache.rocketmq.v2.ExponentialBackoff;
import apache.rocketmq.v2.FilterType;
import apache.rocketmq.v2.ForwardMessageToDeadLetterQueueRequest;
import apache.rocketmq.v2.ForwardMessageToDeadLetterQueueResponse;
import apache.rocketmq.v2.GetOffsetRequest;
import apache.rocketmq.v2.GetOffsetResponse;
import apache.rocketmq.v2.HeartbeatRequest;
import apache.rocketmq.v2.HeartbeatResponse;
import apache.rocketmq.v2.Message;
import apache.rocketmq.v2.MessageQueue;
import apache.rocketmq.v2.MessageType;
import apache.rocketmq.v2.MessagingServiceGrpc;
import apache.rocketmq.v2.Metric;
import apache.rocketmq.v2.NotifyClientTerminationRequest;
import apache.rocketmq.v2.NotifyClientTerminationResponse;
import apache.rocketmq.v2.Permission;
import apache.rocketmq.v2.PullMessageRequest;
import apache.rocketmq.v2.PullMessageResponse;
import apache.rocketmq.v2.QueryAssignmentRequest;
import apache.rocketmq.v2.QueryAssignmentResponse;
import apache.rocketmq.v2.QueryOffsetRequest;
import apache.rocketmq.v2.QueryOffsetResponse;
import apache.rocketmq.v2.QueryRouteRequest;
import apache.rocketmq.v2.QueryRouteResponse;
import apache.rocketmq.v2.ReceiveMessageRequest;
import apache.rocketmq.v2.ReceiveMessageResponse;
import apache.rocketmq.v2.RecallMessageRequest;
import apache.rocketmq.v2.RecallMessageResponse;
import apache.rocketmq.v2.Resource;
import apache.rocketmq.v2.RetryPolicy;
import apache.rocketmq.v2.SendMessageRequest;
import apache.rocketmq.v2.SendMessageResponse;
import apache.rocketmq.v2.SendResultEntry;
import apache.rocketmq.v2.Settings;
import apache.rocketmq.v2.Status;
import apache.rocketmq.v2.Subscription;
import apache.rocketmq.v2.SyncLiteSubscriptionRequest;
import apache.rocketmq.v2.SyncLiteSubscriptionResponse;
import apache.rocketmq.v2.SystemProperties;
import apache.rocketmq.v2.TelemetryCommand;
import apache.rocketmq.v2.UpdateOffsetRequest;
import apache.rocketmq.v2.UpdateOffsetResponse;
import com.google.protobuf.ByteString;
import com.google.protobuf.util.Durations;
import com.google.protobuf.util.Timestamps;
import io.grpc.stub.StreamObserver;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * gRPC implementation of {@code apache.rocketmq.v2.MessagingService} for the local
 * RocketMQ 5.x proxy-protocol simulator.
 *
 * <p>Supported: Telemetry settings handshake, QueryRoute, QueryAssignment, SendMessage
 * (normal/delay), ReceiveMessage (POP + long polling), AckMessage, ChangeInvisibleDuration,
 * Heartbeat and NotifyClientTermination. Unsupported RPCs return an explicit
 * {@code NOT_IMPLEMENTED} status in the protocol response rather than a transport error.
 */
final class RocketmqGrpcService extends MessagingServiceGrpc.MessagingServiceImplBase {

    private static final Logger log = LoggerFactory.getLogger(RocketmqGrpcService.class);
    private static final List<MessageType> ACCEPT_MESSAGE_TYPES = List.of(
            MessageType.NORMAL, MessageType.FIFO, MessageType.DELAY, MessageType.TRANSACTION,
            MessageType.PRIORITY, MessageType.LITE);
    private static final long MAX_RECEIVE_BATCH = 256L;
    private static final long MAX_HOLD_MS = 120_000L;
    private static final long MAX_INVISIBLE_MS = 24L * 60 * 60 * 1000;

    private final RocketmqGrpcBroker broker;
    private final RocketmqGrpcProperties properties;
    private final String advertisedHost;
    private final int localPort;

    RocketmqGrpcService(RocketmqGrpcBroker broker, RocketmqGrpcProperties properties,
            String advertisedHost, int localPort) {
        this.broker = broker;
        this.properties = properties;
        this.advertisedHost = advertisedHost == null ? "" : advertisedHost.trim();
        this.localPort = localPort;
    }

    // ------------------------------------------------------------------ client session / telemetry

    @Override
    public StreamObserver<TelemetryCommand> telemetry(StreamObserver<TelemetryCommand> responseObserver) {
        return new StreamObserver<>() {
            @Override
            public void onNext(TelemetryCommand command) {
                if (command.getCommandCase() != TelemetryCommand.CommandCase.SETTINGS) {
                    return;
                }
                Settings clientSettings = command.getSettings();
                if (clientSettings.getPubSubCase() == Settings.PubSubCase.PUBSUB_NOT_SET) {
                    sendTelemetry(responseObserver, TelemetryCommand.newBuilder()
                            .setStatus(status(Code.BAD_REQUEST, "settings must contain publishing or subscription"))
                            .build());
                    return;
                }
                Settings merged = mergeSettings(clientSettings);
                sendTelemetry(responseObserver, TelemetryCommand.newBuilder()
                        .setStatus(statusOk())
                        .setSettings(merged)
                        .build());
            }

            @Override
            public void onError(Throwable t) {
                log.debug("telemetry stream closed with error: {}", t.getMessage());
            }

            @Override
            public void onCompleted() {
                try {
                    responseObserver.onCompleted();
                } catch (RuntimeException ignored) {
                    // client disconnected
                }
            }
        };
    }

    private static void sendTelemetry(StreamObserver<TelemetryCommand> observer, TelemetryCommand command) {
        try {
            observer.onNext(command);
        } catch (RuntimeException e) {
            log.debug("failed to write telemetry response: {}", e.getMessage());
        }
    }

    private Settings mergeSettings(Settings clientSettings) {
        Settings.Builder builder = clientSettings.toBuilder();
        if (clientSettings.hasSubscription()) {
            Subscription.Builder subscription = builder.getSubscriptionBuilder();
            subscription.setReceiveBatchSize(Math.max(1, properties.getReceiveBatchSize()));
            subscription.setLongPollingTimeout(Durations.fromMillis(longPollTimeoutMs()));
            ensureRetryPolicy(builder);
        } else if (clientSettings.hasPublishing()) {
            builder.getPublishingBuilder().setMaxBodySize(Math.max(1, properties.getMaxMessageSize()));
            ensureRetryPolicy(builder);
        }
        builder.setMetric(Metric.newBuilder().setOn(false));
        return builder.build();
    }

    private static void ensureRetryPolicy(Settings.Builder builder) {
        RetryPolicy.Builder policy = builder.getBackoffPolicyBuilder();
        if (policy.getMaxAttempts() <= 0) {
            policy.setMaxAttempts(3);
        }
        if (policy.getStrategyCase() == RetryPolicy.StrategyCase.STRATEGY_NOT_SET) {
            policy.setExponentialBackoff(ExponentialBackoff.newBuilder()
                    .setInitial(Durations.fromMillis(100))
                    .setMax(Durations.fromMillis(3000))
                    .setMultiplier(2.0f)
                    .build());
        }
    }

    @Override
    public void heartbeat(HeartbeatRequest request, StreamObserver<HeartbeatResponse> responseObserver) {
        responseObserver.onNext(HeartbeatResponse.newBuilder().setStatus(statusOk()).build());
        responseObserver.onCompleted();
    }

    @Override
    public void notifyClientTermination(NotifyClientTerminationRequest request,
            StreamObserver<NotifyClientTerminationResponse> responseObserver) {
        responseObserver.onNext(NotifyClientTerminationResponse.newBuilder().setStatus(statusOk()).build());
        responseObserver.onCompleted();
    }

    // ------------------------------------------------------------------ route / assignment

    @Override
    public void queryRoute(QueryRouteRequest request, StreamObserver<QueryRouteResponse> responseObserver) {
        String topic = request.getTopic().getName();
        Status invalid = validateTopic(topic);
        if (invalid != null) {
            responseObserver.onNext(QueryRouteResponse.newBuilder().setStatus(invalid).build());
            responseObserver.onCompleted();
            return;
        }
        Endpoints endpoints = routeEndpoints(request.getEndpoints());
        Broker brokerInfo = brokerInfo(endpoints);
        QueryRouteResponse.Builder response = QueryRouteResponse.newBuilder().setStatus(statusOk());
        for (int i = 0; i < queueNums(); i++) {
            response.addMessageQueues(messageQueue(request.getTopic(), i, brokerInfo));
        }
        responseObserver.onNext(response.build());
        responseObserver.onCompleted();
    }

    @Override
    public void queryAssignment(QueryAssignmentRequest request,
            StreamObserver<QueryAssignmentResponse> responseObserver) {
        Status invalid = validateTopic(request.getTopic().getName());
        if (invalid == null) {
            invalid = validateGroup(request.getGroup().getName());
        }
        if (invalid != null) {
            responseObserver.onNext(QueryAssignmentResponse.newBuilder().setStatus(invalid).build());
            responseObserver.onCompleted();
            return;
        }
        Broker brokerInfo = brokerInfo(routeEndpoints(request.getEndpoints()));
        QueryAssignmentResponse.Builder response = QueryAssignmentResponse.newBuilder().setStatus(statusOk());
        for (int i = 0; i < queueNums(); i++) {
            MessageQueue mq = messageQueue(request.getTopic(), i, brokerInfo);
            response.addAssignments(Assignment.newBuilder().setMessageQueue(mq).build());
        }
        responseObserver.onNext(response.build());
        responseObserver.onCompleted();
    }

    private MessageQueue messageQueue(Resource topic, int queueId, Broker broker) {
        return MessageQueue.newBuilder()
                .setTopic(topic)
                .setId(queueId)
                .setPermission(Permission.READ_WRITE)
                .setBroker(broker)
                .addAllAcceptMessageTypes(ACCEPT_MESSAGE_TYPES)
                .build();
    }

    private Broker brokerInfo(Endpoints endpoints) {
        return Broker.newBuilder()
                .setName(properties.getBrokerName() == null || properties.getBrokerName().isBlank()
                        ? "broker-a" : properties.getBrokerName())
                .setId(0)
                .setEndpoints(endpoints)
                .build();
    }

    private Endpoints routeEndpoints(Endpoints requested) {
        AddressScheme scheme = requested.getScheme();
        if (scheme == AddressScheme.ADDRESS_SCHEME_UNSPECIFIED) {
            scheme = AddressScheme.IPv4;
        }
        Endpoints.Builder builder = Endpoints.newBuilder().setScheme(scheme);
        if (requested.getAddressesCount() > 0) {
            for (Address address : requested.getAddressesList()) {
                String host = advertisedHost.isEmpty() ? address.getHost() : advertisedHost;
                int port = address.getPort() > 0 ? address.getPort() : localPort;
                builder.addAddresses(Address.newBuilder().setHost(host).setPort(port).build());
            }
        } else {
            builder.addAddresses(Address.newBuilder()
                    .setHost(advertisedHost.isEmpty() ? "127.0.0.1" : advertisedHost)
                    .setPort(localPort)
                    .build());
        }
        return builder.build();
    }

    private int queueNums() {
        return Math.max(1, properties.getQueueNums());
    }

    private long longPollTimeoutMs() {
        return Math.max(100L, Math.min(MAX_HOLD_MS, properties.getLongPollTimeoutMs()));
    }

    // ------------------------------------------------------------------ send

    @Override
    public void sendMessage(SendMessageRequest request, StreamObserver<SendMessageResponse> responseObserver) {
        SendMessageResponse.Builder response = SendMessageResponse.newBuilder();
        if (request.getMessagesCount() == 0) {
            response.setStatus(status(Code.BAD_REQUEST, "no message to send"));
            responseObserver.onNext(response.build());
            responseObserver.onCompleted();
            return;
        }
        List<SendResultEntry> entries = new ArrayList<>();
        String expectedTopic = request.getMessages(0).getTopic().getName();
        Set<Code> codes = new LinkedHashSet<>();
        for (Message message : request.getMessagesList()) {
            SendResultEntry entry = sendOne(message, expectedTopic);
            entries.add(entry);
            codes.add(entry.getStatus().getCode());
        }
        response.addAllEntries(entries);
        if (codes.size() == 1) {
            Code code = codes.iterator().next();
            response.setStatus(status(code, code.name()));
        } else {
            response.setStatus(status(Code.MULTIPLE_RESULTS, Code.MULTIPLE_RESULTS.name()));
        }
        responseObserver.onNext(response.build());
        responseObserver.onCompleted();
    }

    private SendResultEntry sendOne(Message message, String expectedTopic) {
        String topic = message.getTopic().getName();
        if (!topic.equals(expectedTopic)) {
            return sendErrorEntry(Code.BAD_REQUEST, "all messages in one SendMessageRequest must use the same topic");
        }
        Status invalid = validateTopic(topic);
        if (invalid != null) {
            return sendErrorEntry(invalid.getCode(), invalid.getMessage());
        }
        SystemProperties props = message.getSystemProperties();
        MessageType type = props.getMessageType();
        if (type == MessageType.MESSAGE_TYPE_UNSPECIFIED) {
            type = MessageType.NORMAL;
        }
        if (type == MessageType.TRANSACTION) {
            return sendErrorEntry(Code.NOT_IMPLEMENTED,
                    "transaction messages are not supported by mw-in-one RocketMQ gRPC simulator");
        }
        if (type == MessageType.FIFO) {
            return sendErrorEntry(Code.NOT_IMPLEMENTED,
                    "FIFO/ordered messages are not supported by mw-in-one RocketMQ gRPC simulator");
        }
        if (type == MessageType.PRIORITY || type == MessageType.LITE) {
            return sendErrorEntry(Code.NOT_IMPLEMENTED,
                    "message type " + type.name() + " is not supported by mw-in-one RocketMQ gRPC simulator");
        }
        if (type != MessageType.NORMAL && type != MessageType.DELAY) {
            return sendErrorEntry(Code.BAD_REQUEST, "unsupported message type " + type.name());
        }
        int size = message.getBody().size();
        int maxMessageSize = Math.max(1, properties.getMaxMessageSize());
        if (size > maxMessageSize) {
            return sendErrorEntry(Code.MESSAGE_BODY_TOO_LARGE,
                    "message body size " + size + " exceeds max " + maxMessageSize);
        }
        int queueId = props.getQueueId();
        if (queueId < 0) {
            queueId = Math.floorMod(message.getSystemProperties().getMessageId().hashCode(), queueNums());
        }
        if (queueId >= queueNums()) {
            return sendErrorEntry(Code.BAD_REQUEST,
                    "queue_id " + queueId + " is out of range [0, " + (queueNums() - 1) + "]");
        }
        if (type == MessageType.DELAY && !props.hasDeliveryTimestamp()) {
            return sendErrorEntry(Code.BAD_REQUEST, "DELAY message requires delivery_timestamp");
        }

        RocketmqGrpcBroker.StoredMessage stored = new RocketmqGrpcBroker.StoredMessage();
        stored.topic = topic;
        stored.resourceNamespace = message.getTopic().getResourceNamespace();
        stored.queueId = queueId;
        stored.messageId = props.getMessageId();
        stored.body = message.getBody().toByteArray();
        stored.tag = props.hasTag() ? props.getTag() : null;
        stored.keys = props.getKeysList().isEmpty()
                ? new ArrayList<>() : new ArrayList<>(props.getKeysList());
        stored.userProperties = new LinkedHashMap<>(message.getUserPropertiesMap());
        stored.bornHost = props.getBornHost() == null || props.getBornHost().isBlank()
                ? "127.0.0.1" : props.getBornHost();
        stored.bornTimestamp = props.hasBornTimestamp()
                ? Timestamps.toMillis(props.getBornTimestamp()) : System.currentTimeMillis();
        stored.deliveryTimestamp = props.hasDeliveryTimestamp()
                ? Timestamps.toMillis(props.getDeliveryTimestamp()) : 0L;
        stored.messageType = type;
        stored.hasPriority = props.hasPriority();
        stored.priority = props.getPriority();
        stored.storeHost = "127.0.0.1:" + localPort;
        RocketmqGrpcBroker.AppendResult outcome = broker.append(stored);
        if (!outcome.ok()) {
            return sendErrorEntry(outcome.code(), outcome.message());
        }
        return SendResultEntry.newBuilder()
                .setStatus(statusOk())
                .setOffset(outcome.stored().queueOffset)
                .setMessageId(outcome.stored().messageId)
                .setTransactionId("")
                .setRecallHandle("")
                .build();
    }

    private static SendResultEntry sendErrorEntry(Code code, String message) {
        SendResultEntry.Builder entry = SendResultEntry.newBuilder()
                .setStatus(status(code, message));
        return entry.build();
    }

    // ------------------------------------------------------------------ receive / ack

    @Override
    public void receiveMessage(ReceiveMessageRequest request,
            StreamObserver<ReceiveMessageResponse> responseObserver) {
        String group = request.getGroup().getName();
        String topic = request.getMessageQueue().getTopic().getName();
        Status invalid = validateGroup(group);
        if (invalid == null) {
            invalid = validateTopic(topic);
        }
        if (invalid != null) {
            sendReceiveStatusAndComplete(responseObserver, invalid);
            return;
        }
        FilterType filterType = request.getFilterExpression().getType();
        String expression = request.getFilterExpression().getExpression();
        if (filterType == FilterType.SQL) {
            sendReceiveStatusAndComplete(responseObserver,
                    status(Code.NOT_IMPLEMENTED,
                            "SQL92 filtering is not supported by mw-in-one RocketMQ gRPC simulator; "
                                    + "use TAG filters or filter on the client side"));
            return;
        }
        if (filterType != FilterType.TAG && filterType != FilterType.FILTER_TYPE_UNSPECIFIED) {
            sendReceiveStatusAndComplete(responseObserver,
                    status(Code.ILLEGAL_FILTER_EXPRESSION, "unsupported filter type " + filterType.name()));
            return;
        }
        Predicate<RocketmqGrpcBroker.StoredMessage> filter = tagFilter(expression);
        long holdMs = longPollTimeoutMs();
        if (request.hasLongPollingTimeout()) {
            holdMs = Math.max(0L, Math.min(MAX_HOLD_MS, Durations.toMillis(request.getLongPollingTimeout())));
        }
        long invisibleMs = properties.getInvisibleDurationMs();
        if (!request.getAutoRenew() && request.hasInvisibleDuration()
                && Durations.toMillis(request.getInvisibleDuration()) > 0) {
            invisibleMs = Durations.toMillis(request.getInvisibleDuration());
        }
        invisibleMs = Math.max(1L, Math.min(MAX_INVISIBLE_MS, invisibleMs));
        int batchSize = request.getBatchSize() > 0 ? request.getBatchSize() : properties.getReceiveBatchSize();
        batchSize = (int) Math.max(1L, Math.min(MAX_RECEIVE_BATCH, batchSize));
        int requestedQueueId = request.getMessageQueue().getId();

        List<RocketmqGrpcBroker.ReceivedMessage> messages;
        try {
            messages = broker.receive(topic, requestedQueueId, group, batchSize, invisibleMs, filter, holdMs);
        } catch (RuntimeException e) {
            log.warn("receiveMessage failed for topic={} group={}: {}", topic, group, e.toString());
            sendReceiveStatusAndComplete(responseObserver,
                    status(Code.INTERNAL_SERVER_ERROR, "receive failed: " + e.getMessage()));
            return;
        }
        if (messages.isEmpty()) {
            sendReceiveStatusAndComplete(responseObserver,
                    status(Code.MESSAGE_NOT_FOUND, "no new message"));
            return;
        }
        try {
            responseObserver.onNext(ReceiveMessageResponse.newBuilder()
                    .setStatus(statusOk())
                    .build());
            for (RocketmqGrpcBroker.ReceivedMessage received : messages) {
                responseObserver.onNext(ReceiveMessageResponse.newBuilder()
                        .setMessage(toProtoMessage(received))
                        .build());
            }
            responseObserver.onNext(ReceiveMessageResponse.newBuilder()
                    .setDeliveryTimestamp(Timestamps.fromMillis(System.currentTimeMillis()))
                    .build());
            responseObserver.onCompleted();
        } catch (RuntimeException e) {
            log.debug("receive stream cancelled while writing for topic={} group={}: {}", topic, group,
                    e.getMessage());
        }
    }

    private static void sendReceiveStatusAndComplete(StreamObserver<ReceiveMessageResponse> observer,
            Status status) {
        try {
            observer.onNext(ReceiveMessageResponse.newBuilder().setStatus(status).build());
            observer.onNext(ReceiveMessageResponse.newBuilder()
                    .setDeliveryTimestamp(Timestamps.fromMillis(System.currentTimeMillis()))
                    .build());
            observer.onCompleted();
        } catch (RuntimeException e) {
            log.debug("receive stream cancelled while writing status {}: {}", status.getCode(), e.getMessage());
        }
    }

    private Message toProtoMessage(RocketmqGrpcBroker.ReceivedMessage received) {
        RocketmqGrpcBroker.StoredMessage stored = received.message();
        SystemProperties.Builder system = SystemProperties.newBuilder()
                .setMessageId(stored.messageId)
                .setBodyDigest(Digest.newBuilder()
                        .setType(DigestType.MD5)
                        .setChecksum(md5Hex(stored.body))
                        .build())
                .setBodyEncoding(Encoding.IDENTITY)
                .setMessageType(stored.messageType)
                .setBornHost(stored.bornHost == null ? "" : stored.bornHost)
                .setBornTimestamp(Timestamps.fromMillis(
                        stored.bornTimestamp > 0 ? stored.bornTimestamp : System.currentTimeMillis()))
                .setStoreTimestamp(Timestamps.fromMillis(
                        stored.storeTimestamp > 0 ? stored.storeTimestamp : System.currentTimeMillis()))
                .setStoreHost(stored.storeHost == null ? "" : stored.storeHost)
                .setQueueId(stored.queueId)
                .setQueueOffset(stored.queueOffset)
                .setDeliveryAttempt(received.deliveryAttempt())
                .setReceiptHandle(received.receiptHandle());
        if (stored.tag != null) {
            system.setTag(stored.tag);
        }
        if (!stored.keys.isEmpty()) {
            system.addAllKeys(stored.keys);
        }
        if (stored.deliveryTimestamp > 0) {
            system.setDeliveryTimestamp(Timestamps.fromMillis(stored.deliveryTimestamp));
        }
        if (stored.hasPriority) {
            system.setPriority(stored.priority);
        }
        return Message.newBuilder()
                .setTopic(Resource.newBuilder()
                        .setResourceNamespace(stored.resourceNamespace == null ? "" : stored.resourceNamespace)
                        .setName(stored.topic)
                        .build())
                .setBody(ByteString.copyFrom(stored.body))
                .setSystemProperties(system.build())
                .putAllUserProperties(stored.userProperties)
                .build();
    }

    private Predicate<RocketmqGrpcBroker.StoredMessage> tagFilter(String expression) {
        if (expression == null || expression.isBlank() || "*".equals(expression.trim())) {
            return message -> true;
        }
        Set<String> tags = new LinkedHashSet<>();
        for (String part : expression.split("\\|\\|")) {
            String tag = part.trim();
            if ("*".equals(tag)) {
                return message -> true;
            }
            if (!tag.isEmpty()) {
                tags.add(tag);
            }
        }
        if (tags.isEmpty()) {
            return message -> true;
        }
        return message -> message.tag != null && tags.contains(message.tag);
    }

    @Override
    public void ackMessage(AckMessageRequest request, StreamObserver<AckMessageResponse> responseObserver) {
        String group = request.getGroup().getName();
        String topic = request.getTopic().getName();
        Status invalid = validateGroup(group);
        if (invalid == null) {
            invalid = validateTopic(topic);
        }
        if (invalid != null) {
            responseObserver.onNext(AckMessageResponse.newBuilder().setStatus(invalid).build());
            responseObserver.onCompleted();
            return;
        }
        List<AckMessageResultEntry> entries = new ArrayList<>();
        Code resultCode = Code.OK;
        String resultMessage = Code.OK.name();
        for (AckMessageEntry entry : request.getEntriesList()) {
            RocketmqGrpcBroker.AckOutcome outcome = broker.ack(group, topic,
                    entry.getMessageId(), entry.getReceiptHandle());
            Status entryStatus = outcome.success()
                    ? statusOk()
                    : status(Code.INVALID_RECEIPT_HANDLE, outcome.message());
            entries.add(AckMessageResultEntry.newBuilder()
                    .setMessageId(entry.getMessageId())
                    .setReceiptHandle(entry.getReceiptHandle())
                    .setStatus(entryStatus)
                    .build());
            if (!outcome.success() && resultCode == Code.OK) {
                resultCode = Code.INVALID_RECEIPT_HANDLE;
                resultMessage = outcome.message();
            }
        }
        responseObserver.onNext(AckMessageResponse.newBuilder()
                .setStatus(status(resultCode, resultMessage))
                .addAllEntries(entries)
                .build());
        responseObserver.onCompleted();
    }

    @Override
    public void changeInvisibleDuration(ChangeInvisibleDurationRequest request,
            StreamObserver<ChangeInvisibleDurationResponse> responseObserver) {
        String group = request.getGroup().getName();
        String topic = request.getTopic().getName();
        Status invalid = validateGroup(group);
        if (invalid == null) {
            invalid = validateTopic(topic);
        }
        if (invalid == null && (request.getMessageId().isBlank() || request.getReceiptHandle().isBlank())) {
            invalid = status(Code.INVALID_RECEIPT_HANDLE, "message_id and receipt_handle are required");
        }
        long deltaMs = Durations.toMillis(request.getInvisibleDuration());
        if (invalid == null && deltaMs <= 0) {
            invalid = status(Code.ILLEGAL_INVISIBLE_TIME, "invisible_duration must be positive");
        }
        if (invalid != null) {
            responseObserver.onNext(ChangeInvisibleDurationResponse.newBuilder().setStatus(invalid).build());
            responseObserver.onCompleted();
            return;
        }
        RocketmqGrpcBroker.ChangeInvisibleOutcome outcome = broker.changeInvisible(group, topic,
                request.getMessageId(), request.getReceiptHandle(),
                Math.min(MAX_INVISIBLE_MS, deltaMs));
        if (!outcome.ok()) {
            responseObserver.onNext(ChangeInvisibleDurationResponse.newBuilder()
                    .setStatus(status(Code.INVALID_RECEIPT_HANDLE, outcome.message()))
                    .build());
            responseObserver.onCompleted();
            return;
        }
        responseObserver.onNext(ChangeInvisibleDurationResponse.newBuilder()
                .setStatus(statusOk())
                .setReceiptHandle(outcome.receiptHandle())
                .build());
        responseObserver.onCompleted();
    }

    // ------------------------------------------------------------------ unsupported RPCs

    @Override
    public void forwardMessageToDeadLetterQueue(ForwardMessageToDeadLetterQueueRequest request,
            StreamObserver<ForwardMessageToDeadLetterQueueResponse> responseObserver) {
        responseObserver.onNext(ForwardMessageToDeadLetterQueueResponse.newBuilder()
                .setStatus(notImplemented("forwardMessageToDeadLetterQueue"))
                .build());
        responseObserver.onCompleted();
    }

    @Override
    public void pullMessage(PullMessageRequest request, StreamObserver<PullMessageResponse> responseObserver) {
        responseObserver.onNext(PullMessageResponse.newBuilder()
                .setStatus(status(Code.NOT_IMPLEMENTED,
                        "PullMessage is not supported by mw-in-one RocketMQ gRPC simulator; "
                                + "use ReceiveMessage (POP) + AckMessage"))
                .build());
        responseObserver.onCompleted();
    }

    @Override
    public void updateOffset(UpdateOffsetRequest request, StreamObserver<UpdateOffsetResponse> responseObserver) {
        responseObserver.onNext(UpdateOffsetResponse.newBuilder()
                .setStatus(notImplemented("updateOffset"))
                .build());
        responseObserver.onCompleted();
    }

    @Override
    public void getOffset(GetOffsetRequest request, StreamObserver<GetOffsetResponse> responseObserver) {
        responseObserver.onNext(GetOffsetResponse.newBuilder()
                .setStatus(notImplemented("getOffset"))
                .build());
        responseObserver.onCompleted();
    }

    @Override
    public void queryOffset(QueryOffsetRequest request, StreamObserver<QueryOffsetResponse> responseObserver) {
        responseObserver.onNext(QueryOffsetResponse.newBuilder()
                .setStatus(notImplemented("queryOffset"))
                .build());
        responseObserver.onCompleted();
    }

    @Override
    public void endTransaction(EndTransactionRequest request,
            StreamObserver<EndTransactionResponse> responseObserver) {
        responseObserver.onNext(EndTransactionResponse.newBuilder()
                .setStatus(notImplemented("endTransaction"))
                .build());
        responseObserver.onCompleted();
    }

    @Override
    public void recallMessage(RecallMessageRequest request, StreamObserver<RecallMessageResponse> responseObserver) {
        responseObserver.onNext(RecallMessageResponse.newBuilder()
                .setStatus(notImplemented("recallMessage"))
                .build());
        responseObserver.onCompleted();
    }

    @Override
    public void syncLiteSubscription(SyncLiteSubscriptionRequest request,
            StreamObserver<SyncLiteSubscriptionResponse> responseObserver) {
        responseObserver.onNext(SyncLiteSubscriptionResponse.newBuilder()
                .setStatus(notImplemented("syncLiteSubscription"))
                .build());
        responseObserver.onCompleted();
    }

    // ------------------------------------------------------------------ helpers / validation

    private static Status validateTopic(String topic) {
        if (topic == null || topic.isBlank()) {
            return status(Code.ILLEGAL_TOPIC, "topic is required");
        }
        if (topic.getBytes(StandardCharsets.UTF_8).length > 127) {
            return status(Code.ILLEGAL_TOPIC, "topic is too long (max 127 UTF-8 bytes)");
        }
        return null;
    }

    private static Status validateGroup(String group) {
        if (group == null || group.isBlank()) {
            return status(Code.ILLEGAL_CONSUMER_GROUP, "consumer group is required");
        }
        return null;
    }

    private static Status status(Code code, String message) {
        return Status.newBuilder().setCode(code).setMessage(message == null ? "" : message).build();
    }

    private static Status statusOk() {
        return status(Code.OK, Code.OK.name());
    }

    private static Status notImplemented(String rpc) {
        return status(Code.NOT_IMPLEMENTED,
                rpc + " is not implemented by mw-in-one RocketMQ gRPC simulator");
    }

    private static String md5Hex(byte[] body) {
        try {
            byte[] digest = MessageDigest.getInstance("MD5").digest(body == null ? new byte[0] : body);
            StringBuilder sb = new StringBuilder(digest.length * 2);
            for (byte b : digest) {
                sb.append(String.format("%02X", b));
            }
            return sb.toString().toUpperCase(Locale.ROOT);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("MD5 is not available", e);
        }
    }
}
