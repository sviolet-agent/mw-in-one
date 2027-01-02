package io.mwone.plugins.rocketmq.grpc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import apache.rocketmq.v2.AckMessageEntry;
import apache.rocketmq.v2.AckMessageRequest;
import apache.rocketmq.v2.AckMessageResponse;
import apache.rocketmq.v2.Address;
import apache.rocketmq.v2.AddressScheme;
import apache.rocketmq.v2.AckMessageResultEntry;
import apache.rocketmq.v2.ChangeInvisibleDurationRequest;
import apache.rocketmq.v2.ChangeInvisibleDurationResponse;
import apache.rocketmq.v2.ClientType;
import apache.rocketmq.v2.Code;
import apache.rocketmq.v2.EndTransactionRequest;
import apache.rocketmq.v2.Endpoints;
import apache.rocketmq.v2.ExponentialBackoff;
import apache.rocketmq.v2.FilterExpression;
import apache.rocketmq.v2.FilterType;
import apache.rocketmq.v2.GetOffsetRequest;
import apache.rocketmq.v2.Message;
import apache.rocketmq.v2.MessageQueue;
import apache.rocketmq.v2.MessageType;
import apache.rocketmq.v2.MessagingServiceGrpc;
import apache.rocketmq.v2.Permission;
import apache.rocketmq.v2.Publishing;
import apache.rocketmq.v2.PullMessageRequest;
import apache.rocketmq.v2.QueryAssignmentRequest;
import apache.rocketmq.v2.QueryAssignmentResponse;
import apache.rocketmq.v2.QueryOffsetRequest;
import apache.rocketmq.v2.QueryRouteRequest;
import apache.rocketmq.v2.QueryRouteResponse;
import apache.rocketmq.v2.ReceiveMessageRequest;
import apache.rocketmq.v2.ReceiveMessageResponse;
import apache.rocketmq.v2.Resource;
import apache.rocketmq.v2.RetryPolicy;
import apache.rocketmq.v2.SendMessageRequest;
import apache.rocketmq.v2.SendMessageResponse;
import apache.rocketmq.v2.SendResultEntry;
import apache.rocketmq.v2.Settings;
import apache.rocketmq.v2.Status;
import apache.rocketmq.v2.Subscription;
import apache.rocketmq.v2.SubscriptionEntry;
import apache.rocketmq.v2.SystemProperties;
import apache.rocketmq.v2.TelemetryCommand;
import apache.rocketmq.v2.UpdateOffsetRequest;
import com.google.protobuf.ByteString;
import com.google.protobuf.util.Durations;
import com.google.protobuf.util.Timestamps;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.StreamObserver;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Protocol-level regression for the gRPC simulator using the unshaded generated protocol
 * stubs. Official Java client coverage lives in {@link RocketmqGrpcClientsTest}.
 */
class RocketmqGrpcServiceTest {

    private RocketmqGrpcProperties properties;
    private RocketmqGrpcBroker broker;
    private RocketmqGrpcServer server;
    private ManagedChannel channel;
    private MessagingServiceGrpc.MessagingServiceBlockingStub stub;
    private MessagingServiceGrpc.MessagingServiceStub asyncStub;
    private int port;

    @BeforeEach
    void setUp() {
        properties = new RocketmqGrpcProperties();
        properties.setQueueNums(2);
        properties.setLongPollTimeoutMs(500);
        properties.setReceiveBatchSize(8);
        properties.setInvisibleDurationMs(60_000);
        properties.setMaxMessageSize(4 * 1024 * 1024);
        broker = new RocketmqGrpcBroker(properties);
        port = TestPorts.allocate();
        server = new RocketmqGrpcServer(broker, properties, "", port);
        server.start();
        channel = ManagedChannelBuilder.forAddress("127.0.0.1", port).usePlaintext().build();
        stub = MessagingServiceGrpc.newBlockingStub(channel);
        asyncStub = MessagingServiceGrpc.newStub(channel);
    }

    @AfterEach
    void tearDown() throws Exception {
        if (channel != null) {
            channel.shutdownNow();
            channel.awaitTermination(2, TimeUnit.SECONDS);
        }
        if (server != null) {
            server.stop();
        }
    }

    @Test
    void telemetryMergesSubscriptionAndPublishingSettings() throws Exception {
        TelemetryCommand subResponse = exchangeTelemetry(subscriptionSettings());
        assertEquals(Code.OK, subResponse.getStatus().getCode(), subResponse.getStatus().toString());
        Settings merged = subResponse.getSettings();
        assertEquals(8, merged.getSubscription().getReceiveBatchSize());
        assertEquals(500L, Durations.toMillis(merged.getSubscription().getLongPollingTimeout()));
        assertNotNull(merged.getBackoffPolicy());
        assertEquals(RetryPolicy.StrategyCase.EXPONENTIAL_BACKOFF, merged.getBackoffPolicy().getStrategyCase());
        assertTrue(merged.getBackoffPolicy().getMaxAttempts() > 0);
        ExponentialBackoff backoff = merged.getBackoffPolicy().getExponentialBackoff();
        assertEquals(100L, Durations.toMillis(backoff.getInitial()));
        assertEquals(3000L, Durations.toMillis(backoff.getMax()));
        assertFalse(merged.getMetric().getOn());

        TelemetryCommand pubResponse = exchangeTelemetry(publishingSettings());
        assertEquals(Code.OK, pubResponse.getStatus().getCode(), pubResponse.getStatus().toString());
        Settings mergedPub = pubResponse.getSettings();
        assertEquals(properties.getMaxMessageSize(), mergedPub.getPublishing().getMaxBodySize());
        assertEquals(RetryPolicy.StrategyCase.EXPONENTIAL_BACKOFF,
                mergedPub.getBackoffPolicy().getStrategyCase());
        assertFalse(mergedPub.getMetric().getOn());
    }

    @Test
    void queryRouteAndAssignmentExposeAllQueues() {
        Resource topic = topic("route-topic");
        Endpoints endpoints = endpoints();
        QueryRouteResponse route = stub.queryRoute(QueryRouteRequest.newBuilder()
                .setTopic(topic).setEndpoints(endpoints).build());
        assertEquals(Code.OK, route.getStatus().getCode(), route.getStatus().toString());
        assertEquals(2, route.getMessageQueuesCount());
        for (int i = 0; i < route.getMessageQueuesCount(); i++) {
            MessageQueue mq = route.getMessageQueues(i);
            assertEquals("route-topic", mq.getTopic().getName());
            assertEquals(i, mq.getId());
            assertEquals(Permission.READ_WRITE, mq.getPermission());
            assertEquals("broker-a", mq.getBroker().getName());
            assertEquals(0, mq.getBroker().getId());
            assertEquals("127.0.0.1", mq.getBroker().getEndpoints().getAddresses(0).getHost());
            assertEquals(port, mq.getBroker().getEndpoints().getAddresses(0).getPort());
            assertTrue(mq.getAcceptMessageTypesList().contains(MessageType.NORMAL));
            assertTrue(mq.getAcceptMessageTypesList().contains(MessageType.DELAY));
        }

        QueryAssignmentResponse assignment = stub.queryAssignment(QueryAssignmentRequest.newBuilder()
                .setTopic(topic)
                .setGroup(Resource.newBuilder().setName("route-group").build())
                .setEndpoints(endpoints)
                .build());
        assertEquals(Code.OK, assignment.getStatus().getCode(), assignment.getStatus().toString());
        assertEquals(2, assignment.getAssignmentsCount());
        assertEquals(0, assignment.getAssignments(0).getMessageQueue().getId());
        assertEquals(1, assignment.getAssignments(1).getMessageQueue().getId());
    }

    @Test
    void tagFilterLeaseAckAndInvalidReceiptHandle() {
        String topic = "tag-topic";
        List<Message> messages = List.of(
                message(topic, 0, "TagA", "one", MessageType.NORMAL, 0, Map.of("k", "v")),
                message(topic, 0, "TagB", "skip", MessageType.NORMAL, 0, Map.of()),
                message(topic, 0, "TagC", "two", MessageType.NORMAL, 0, Map.of()),
                message(topic, 0, null, "untagged", MessageType.NORMAL, 0, Map.of()));
        SendMessageResponse send = stub.sendMessage(SendMessageRequest.newBuilder()
                .addAllMessages(messages).build());
        assertEquals(Code.OK, send.getStatus().getCode(), send.getStatus().toString());
        assertEquals(4, send.getEntriesCount());
        for (SendResultEntry entry : send.getEntriesList()) {
            assertEquals(Code.OK, entry.getStatus().getCode());
            assertTrue(entry.getMessageId().length() >= 32);
        }

        List<ReceiveMessageResponse> first = receive(topic, 0, "tag-group", FilterType.TAG,
                "TagA || TagC", 10, 200, 60_000, false);
        assertEquals(Code.OK, receiveStatus(first).getCode(), receiveStatus(first).toString());
        List<Message> delivered = deliveredMessages(first);
        assertEquals(2, delivered.size());
        HashSet<String> tags = new HashSet<>();
        HashSet<String> bodies = new HashSet<>();
        String handleA = null;
        String handleC = null;
        for (Message message : delivered) {
            tags.add(message.getSystemProperties().getTag());
            bodies.add(message.getBody().toStringUtf8());
            assertFalse(message.getSystemProperties().getReceiptHandle().isBlank());
            if ("TagA".equals(message.getSystemProperties().getTag())) {
                handleA = message.getSystemProperties().getReceiptHandle();
                assertEquals("v", message.getUserPropertiesMap().get("k"));
                assertEquals("one", message.getBody().toStringUtf8());
            } else {
                handleC = message.getSystemProperties().getReceiptHandle();
            }
        }
        assertEquals(new HashSet<>(List.of("TagA", "TagC")), tags);
        assertEquals(new HashSet<>(List.of("one", "two")), bodies);

        // Leased messages are invisible to a second receive before ACK.
        List<ReceiveMessageResponse> second = receive(topic, 0, "tag-group", FilterType.TAG,
                "TagA || TagC", 10, 0, 60_000, false);
        assertEquals(Code.MESSAGE_NOT_FOUND, receiveStatus(second).getCode(), second.toString());

        // A stale/wrong receipt handle is rejected explicitly.
        AckMessageResponse wrong = stub.ackMessage(AckMessageRequest.newBuilder()
                .setGroup(Resource.newBuilder().setName("tag-group").build())
                .setTopic(Resource.newBuilder().setName(topic).build())
                .addEntries(AckMessageEntry.newBuilder()
                        .setMessageId(delivered.get(0).getSystemProperties().getMessageId())
                        .setReceiptHandle("wrong-handle").build())
                .build());
        assertEquals(Code.INVALID_RECEIPT_HANDLE, wrong.getStatus().getCode(), wrong.toString());

        // Correct handles succeed.
        List<AckMessageEntry> ackEntries = new ArrayList<>();
        for (Message message : delivered) {
            ackEntries.add(AckMessageEntry.newBuilder()
                    .setMessageId(message.getSystemProperties().getMessageId())
                    .setReceiptHandle(message.getSystemProperties().getReceiptHandle()).build());
        }
        AckMessageResponse acked = stub.ackMessage(AckMessageRequest.newBuilder()
                .setGroup(Resource.newBuilder().setName("tag-group").build())
                .setTopic(Resource.newBuilder().setName(topic).build())
                .addAllEntries(ackEntries).build());
        assertEquals(Code.OK, acked.getStatus().getCode(), acked.toString());
        for (AckMessageResultEntry entry : acked.getEntriesList()) {
            assertEquals(Code.OK, entry.getStatus().getCode());
        }
        assertTrue(handleA != null && handleC != null);

        List<ReceiveMessageResponse> afterAck = receive(topic, 0, "tag-group", FilterType.TAG,
                "TagA || TagC", 10, 0, 60_000, false);
        assertEquals(Code.MESSAGE_NOT_FOUND, receiveStatus(afterAck).getCode(), afterAck.toString());

        // ACK is idempotent.
        AckMessageResponse repeat = stub.ackMessage(AckMessageRequest.newBuilder()
                .setGroup(Resource.newBuilder().setName("tag-group").build())
                .setTopic(Resource.newBuilder().setName(topic).build())
                .addAllEntries(ackEntries).build());
        assertEquals(Code.OK, repeat.getStatus().getCode(), repeat.toString());
    }

    @Test
    void longPollingReceiveWakesWhenMessageArrives() throws Exception {
        String topic = "long-poll-topic";
        CompletableFuture<List<ReceiveMessageResponse>> future = CompletableFuture.supplyAsync(() ->
                receive(topic, 0, "long-poll-group", FilterType.TAG, "*", 1, 3000, 60_000, false));
        Thread.sleep(250);
        sendOne(topic, 0, "late", "TagA");
        List<ReceiveMessageResponse> responses = future.get(2, TimeUnit.SECONDS);
        assertEquals(Code.OK, receiveStatus(responses).getCode(), responses.toString());
        assertEquals(1, deliveredMessages(responses).size());
        assertEquals("late", deliveredMessages(responses).get(0).getBody().toStringUtf8());
    }

    @Test
    void delayedMessageWaitsForDeliveryTimestamp() throws Exception {
        String topic = "delay-topic";
        long deliveryAt = System.currentTimeMillis() + 400;
        SendMessageResponse send = stub.sendMessage(SendMessageRequest.newBuilder()
                .addMessages(message(topic, 0, "TagA", "delayed", MessageType.DELAY, deliveryAt, Map.of()))
                .build());
        assertEquals(Code.OK, send.getStatus().getCode(), send.getStatus().toString());
        List<ReceiveMessageResponse> early = receive(topic, 0, "delay-group", FilterType.TAG,
                "*", 10, 0, 60_000, false);
        assertEquals(Code.MESSAGE_NOT_FOUND, receiveStatus(early).getCode(), early.toString());
        Thread.sleep(550);
        List<ReceiveMessageResponse> later = receive(topic, 0, "delay-group", FilterType.TAG,
                "*", 10, 200, 60_000, false);
        assertEquals(Code.OK, receiveStatus(later).getCode(), later.toString());
        assertEquals("delayed", deliveredMessages(later).get(0).getBody().toStringUtf8());
    }

    @Test
    void sqlFilterAndUnsupportedRpcsReturnNotImplementedStatus() {
        String topic = "unsupported-topic";
        List<ReceiveMessageResponse> sql = receive(topic, 0, "sql-group", FilterType.SQL,
                "a between 0 and 3", 10, 0, 60_000, false);
        assertEquals(Code.NOT_IMPLEMENTED, receiveStatus(sql).getCode(), sql.toString());
        assertTrue(receiveStatus(sql).getMessage().contains("SQL92"));

        SendMessageResponse tx = stub.sendMessage(SendMessageRequest.newBuilder()
                .addMessages(message(topic, 0, "TagA", "tx", MessageType.TRANSACTION, 0, Map.of()))
                .build());
        assertEquals(Code.NOT_IMPLEMENTED, tx.getStatus().getCode(), tx.toString());
        assertEquals(Code.NOT_IMPLEMENTED, tx.getEntries(0).getStatus().getCode());
        assertTrue(tx.getEntries(0).getStatus().getMessage().contains("transaction messages are not supported"));

        SendMessageResponse fifo = stub.sendMessage(SendMessageRequest.newBuilder()
                .addMessages(message(topic, 0, "TagA", "fifo", MessageType.FIFO, 0, Map.of()))
                .build());
        assertEquals(Code.NOT_IMPLEMENTED, fifo.getStatus().getCode(), fifo.toString());
        assertTrue(fifo.getEntries(0).getStatus().getMessage().contains("FIFO/ordered messages are not supported"));

        SendMessageResponse priority = stub.sendMessage(SendMessageRequest.newBuilder()
                .addMessages(message(topic, 0, "TagA", "priority", MessageType.PRIORITY, 0, Map.of()))
                .build());
        assertEquals(Code.NOT_IMPLEMENTED, priority.getStatus().getCode(), priority.toString());

        List<apache.rocketmq.v2.PullMessageResponse> pullResponses = new ArrayList<>();
        stub.pullMessage(PullMessageRequest.getDefaultInstance()).forEachRemaining(pullResponses::add);
        assertEquals(Code.NOT_IMPLEMENTED, pullResponses.get(0).getStatus().getCode());
        assertEquals(Code.NOT_IMPLEMENTED,
                stub.endTransaction(EndTransactionRequest.getDefaultInstance()).getStatus().getCode());
        assertEquals(Code.NOT_IMPLEMENTED,
                stub.updateOffset(UpdateOffsetRequest.getDefaultInstance()).getStatus().getCode());
        assertEquals(Code.NOT_IMPLEMENTED,
                stub.getOffset(GetOffsetRequest.getDefaultInstance()).getStatus().getCode());
        assertEquals(Code.NOT_IMPLEMENTED,
                stub.queryOffset(QueryOffsetRequest.getDefaultInstance()).getStatus().getCode());

        // Rejected message types never enter the topic.
        List<ReceiveMessageResponse> none = receive(topic, 0, "after-reject", FilterType.TAG,
                "*", 10, 0, 60_000, false);
        assertEquals(Code.MESSAGE_NOT_FOUND, receiveStatus(none).getCode(), none.toString());
    }

    @Test
    void invalidSendAndReceiveParametersReturnProtocolErrors() {
        SendMessageResponse empty = stub.sendMessage(SendMessageRequest.getDefaultInstance());
        assertEquals(Code.BAD_REQUEST, empty.getStatus().getCode(), empty.toString());

        SendMessageResponse outOfRange = stub.sendMessage(SendMessageRequest.newBuilder()
                .addMessages(message("bad-queue-topic", 9, "TagA", "x", MessageType.NORMAL, 0, Map.of()))
                .build());
        assertEquals(Code.BAD_REQUEST, outOfRange.getEntries(0).getStatus().getCode(), outOfRange.toString());

        QueryRouteResponse emptyTopic = stub.queryRoute(QueryRouteRequest.getDefaultInstance());
        assertEquals(Code.ILLEGAL_TOPIC, emptyTopic.getStatus().getCode(), emptyTopic.toString());

        QueryAssignmentResponse emptyGroup = stub.queryAssignment(QueryAssignmentRequest.newBuilder()
                .setTopic(Resource.newBuilder().setName("some-topic").build()).build());
        assertEquals(Code.ILLEGAL_CONSUMER_GROUP, emptyGroup.getStatus().getCode(), emptyGroup.toString());

        AckMessageResponse unknown = stub.ackMessage(AckMessageRequest.newBuilder()
                .setGroup(Resource.newBuilder().setName("g").build())
                .setTopic(Resource.newBuilder().setName("t").build())
                .addEntries(AckMessageEntry.newBuilder()
                        .setMessageId("missing").setReceiptHandle("missing").build())
                .build());
        assertEquals(Code.INVALID_RECEIPT_HANDLE, unknown.getStatus().getCode(), unknown.toString());

        ChangeInvisibleDurationResponse badInvisible = stub.changeInvisibleDuration(
                ChangeInvisibleDurationRequest.newBuilder()
                        .setGroup(Resource.newBuilder().setName("g").build())
                        .setTopic(Resource.newBuilder().setName("t").build())
                        .setMessageId("missing")
                        .setReceiptHandle("missing")
                        .setInvisibleDuration(Durations.fromMillis(1000))
                        .build());
        assertEquals(Code.INVALID_RECEIPT_HANDLE, badInvisible.getStatus().getCode(), badInvisible.toString());
    }

    // ------------------------------------------------------------------ helpers

    private TelemetryCommand exchangeTelemetry(Settings settings) throws Exception {
        BlockingQueue<TelemetryCommand> responses = new LinkedBlockingQueue<>();
        AtomicReference<Throwable> error = new AtomicReference<>();
        StreamObserver<TelemetryCommand> request = asyncStub.telemetry(new StreamObserver<>() {
            @Override
            public void onNext(TelemetryCommand value) {
                responses.add(value);
            }

            @Override
            public void onError(Throwable t) {
                error.set(t);
            }

            @Override
            public void onCompleted() {
            }
        });
        request.onNext(TelemetryCommand.newBuilder().setSettings(settings).build());
        TelemetryCommand response = responses.poll(3, TimeUnit.SECONDS);
        request.onCompleted();
        if (response == null) {
            throw new AssertionError("no telemetry response, error=" + error.get());
        }
        return response;
    }

    private Settings subscriptionSettings() {
        return Settings.newBuilder()
                .setClientType(ClientType.PUSH_CONSUMER)
                .setAccessPoint(endpoints())
                .setRequestTimeout(Durations.fromMillis(3000))
                .setSubscription(Subscription.newBuilder()
                        .setGroup(Resource.newBuilder().setName("telemetry-group").build())
                        .addSubscriptions(SubscriptionEntry.newBuilder()
                                .setTopic(Resource.newBuilder().setName("telemetry-topic").build())
                                .setExpression(FilterExpression.newBuilder()
                                        .setType(FilterType.TAG).setExpression("*").build())
                                .build()))
                .build();
    }

    private Settings publishingSettings() {
        return Settings.newBuilder()
                .setClientType(ClientType.PRODUCER)
                .setAccessPoint(endpoints())
                .setRequestTimeout(Durations.fromMillis(3000))
                .setPublishing(Publishing.newBuilder()
                        .addTopics(Resource.newBuilder().setName("telemetry-topic").build())
                        .setValidateMessageType(true)
                        .build())
                .build();
    }

    private Endpoints endpoints() {
        return Endpoints.newBuilder()
                .setScheme(AddressScheme.IPv4)
                .addAddresses(Address.newBuilder().setHost("127.0.0.1").setPort(port).build())
                .build();
    }

    private static Resource topic(String name) {
        return Resource.newBuilder().setName(name).build();
    }

    private Message message(String topic, int queueId, String tag, String body, MessageType type,
            long deliveryAt, Map<String, String> userProperties) {
        SystemProperties.Builder system = SystemProperties.newBuilder()
                .setMessageId(UUID.randomUUID().toString().replace("-", ""))
                .setQueueId(queueId)
                .setMessageType(type)
                .setBornTimestamp(Timestamps.fromMillis(System.currentTimeMillis()))
                .setBornHost("127.0.0.1")
                .setBodyEncoding(apache.rocketmq.v2.Encoding.IDENTITY);
        if (tag != null) {
            system.setTag(tag);
        }
        if (deliveryAt > 0) {
            system.setDeliveryTimestamp(Timestamps.fromMillis(deliveryAt));
        }
        Message.Builder builder = Message.newBuilder()
                .setTopic(topic(topic))
                .setBody(ByteString.copyFrom(body, StandardCharsets.UTF_8))
                .setSystemProperties(system.build());
        if (userProperties != null && !userProperties.isEmpty()) {
            builder.putAllUserProperties(userProperties);
        }
        return builder.build();
    }

    private SendResultEntry sendOne(String topic, int queueId, String body, String tag) {
        SendMessageResponse response = stub.sendMessage(SendMessageRequest.newBuilder()
                .addMessages(message(topic, queueId, tag, body, MessageType.NORMAL, 0, Map.of()))
                .build());
        assertEquals(Code.OK, response.getStatus().getCode(), response.toString());
        assertEquals(1, response.getEntriesCount());
        assertEquals(Code.OK, response.getEntries(0).getStatus().getCode(), response.toString());
        return response.getEntries(0);
    }

    private List<ReceiveMessageResponse> receive(String topic, int queueId, String group, FilterType type,
            String expression, int batchSize, long holdMs, long invisibleMs, boolean autoRenew) {
        ReceiveMessageRequest request = ReceiveMessageRequest.newBuilder()
                .setGroup(Resource.newBuilder().setName(group).build())
                .setMessageQueue(MessageQueue.newBuilder().setTopic(topic(topic)).setId(queueId).build())
                .setFilterExpression(FilterExpression.newBuilder()
                        .setType(type).setExpression(expression).build())
                .setBatchSize(batchSize)
                .setLongPollingTimeout(Durations.fromMillis(holdMs))
                .setInvisibleDuration(Durations.fromMillis(invisibleMs))
                .setAutoRenew(autoRenew)
                .setAttemptId(UUID.randomUUID().toString())
                .build();
        List<ReceiveMessageResponse> responses = new ArrayList<>();
        stub.receiveMessage(request).forEachRemaining(responses::add);
        return responses;
    }

    private static Status receiveStatus(List<ReceiveMessageResponse> responses) {
        for (ReceiveMessageResponse response : responses) {
            if (response.getContentCase() == ReceiveMessageResponse.ContentCase.STATUS) {
                return response.getStatus();
            }
        }
        throw new AssertionError("receive response stream had no status: " + responses);
    }

    private static List<Message> deliveredMessages(List<ReceiveMessageResponse> responses) {
        List<Message> messages = new ArrayList<>();
        for (ReceiveMessageResponse response : responses) {
            if (response.getContentCase() == ReceiveMessageResponse.ContentCase.MESSAGE) {
                messages.add(response.getMessage());
            }
        }
        return messages;
    }
}
