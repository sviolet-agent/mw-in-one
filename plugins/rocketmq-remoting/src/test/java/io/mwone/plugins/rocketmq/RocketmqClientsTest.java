package io.mwone.plugins.rocketmq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.MessageSelector;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.consumer.listener.ConsumeOrderlyStatus;
import org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently;
import org.apache.rocketmq.client.consumer.listener.MessageListenerOrderly;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.LocalTransactionState;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.SendStatus;
import org.apache.rocketmq.client.producer.TransactionListener;
import org.apache.rocketmq.client.producer.TransactionMQProducer;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.common.message.MessageExt;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.env.Environment;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * End-to-end regression with the official RocketMQ 5.5.1 classic Remoting client
 * (DefaultMQProducer / DefaultMQPushConsumer): route lookup, send, long-poll pull, heartbeats,
 * tag filtering and committed offsets.
 */
@SpringBootTest(classes = RocketmqTestApplication.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class RocketmqClientsTest {

    private static final int[] PORTS = TestPorts.allocate(2);
    private static final String NAMESRV = "127.0.0.1:" + PORTS[0];

    @Autowired
    private RocketmqPlugin plugin;

    @Autowired
    private Environment environment;

    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("server.port", () -> "0");
        registry.add("sim.plugins.rocketmq-remoting.namesrv-port", () -> String.valueOf(PORTS[0]));
        registry.add("sim.plugins.rocketmq-remoting.broker-port", () -> String.valueOf(PORTS[1]));
        registry.add("sim.plugins.rocketmq-remoting.queue-nums", () -> "2");
    }

    @Test
    void producerAndPushConsumerExchangeMessagesWithLongPollingAndTags() throws Exception {
        String topic = "mw-topic-" + UUID.randomUUID();
        String group = "mw-group-" + UUID.randomUUID();
        DefaultMQProducer producer = newProducer();
        DefaultMQPushConsumer consumer = newConsumer(group);
        BlockingQueue<MessageExt> received = new LinkedBlockingQueue<>();
        consumer.subscribe(topic, "TagA || TagC");
        consumer.registerMessageListener((MessageListenerConcurrently) (messages, context) -> {
            for (MessageExt message : messages) {
                received.add(message);
            }
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        });
        try {
            producer.start();
            consumer.start();

            // Give the push consumer a moment to finish its first rebalance and start long polling.
            Thread.sleep(1500);

            SendResult first = producer.send(message(topic, "TagA", "one"));
            assertEquals(SendStatus.SEND_OK, first.getSendStatus());
            assertNotNull(first.getMsgId());
            assertFalse(first.getMsgId().isBlank());
            assertEquals(topic, first.getMessageQueue().getTopic());

            // A non-matching tag is filtered by the client-side TAG subscription; no broker-side filter.
            producer.send(message(topic, "TagB", "skip-me"));
            SendResult third = producer.send(message(topic, "TagC", "two"));
            assertEquals(SendStatus.SEND_OK, third.getSendStatus());

            List<MessageExt> got = new ArrayList<>();
            long deadline = System.currentTimeMillis() + 15000;
            while (got.size() < 2 && System.currentTimeMillis() < deadline) {
                MessageExt message = received.poll(500, TimeUnit.MILLISECONDS);
                if (message != null) {
                    got.add(message);
                }
            }
            assertEquals(2, got.size(), "expected exactly the two messages matching TagA || TagC");
            assertEquals("one", new String(got.get(0).getBody(), StandardCharsets.UTF_8));
            assertEquals("TagA", got.get(0).getTags());
            assertEquals("two", new String(got.get(1).getBody(), StandardCharsets.UTF_8));
            assertEquals("TagC", got.get(1).getTags());

            Thread.sleep(500);
            assertTrue(received.poll(200, TimeUnit.MILLISECONDS) == null,
                    "TagB message should have been filtered out");
        } finally {
            shutdown(consumer, producer);
        }
    }

    @Test
    void pushConsumerConsumesMessagesProducedBeforeStartWithFirstOffset() throws Exception {
        String topic = "mw-topic-first-" + UUID.randomUUID();
        String group = "mw-group-first-" + UUID.randomUUID();
        DefaultMQProducer producer = newProducer();
        producer.start();
        try {
            producer.send(message(topic, "TagA", "old-1"));
            producer.send(message(topic, "TagA", "old-2"));
        } finally {
            producer.shutdown();
        }

        DefaultMQPushConsumer consumer = newConsumer(group);
        consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
        BlockingQueue<String> received = new LinkedBlockingQueue<>();
        consumer.subscribe(topic, "*");
        consumer.registerMessageListener((MessageListenerConcurrently) (messages, context) -> {
            for (MessageExt message : messages) {
                received.add(new String(message.getBody(), StandardCharsets.UTF_8));
            }
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        });
        try {
            consumer.start();
            List<String> got = new ArrayList<>();
            long deadline = System.currentTimeMillis() + 25000;
            while (got.size() < 2 && System.currentTimeMillis() < deadline) {
                String value = received.poll(500, TimeUnit.MILLISECONDS);
                if (value != null) {
                    got.add(value);
                }
            }
            assertEquals(java.util.Set.of("old-1", "old-2"), new java.util.HashSet<>(got));
        } finally {
            shutdown(consumer, null);
        }
    }

    @Test
    void committedOffsetResumesConsumptionForSameGroup() throws Exception {
        String topic = "mw-topic-resume-" + UUID.randomUUID();
        String group = "mw-group-resume-" + UUID.randomUUID();
        DefaultMQProducer producer = newProducer();
        producer.start();
        try {
            producer.send(message(topic, "TagA", "m1"));
            producer.send(message(topic, "TagA", "m2"));

            DefaultMQPushConsumer first = newConsumer(group);
            first.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
            BlockingQueue<String> firstReceived = new LinkedBlockingQueue<>();
            first.subscribe(topic, "*");
            first.registerMessageListener((MessageListenerConcurrently) (messages, context) -> {
                for (MessageExt message : messages) {
                    firstReceived.add(new String(message.getBody(), StandardCharsets.UTF_8));
                }
                return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
            });
            try {
                first.start();
                waitUntil(() -> firstReceived.size() >= 2, 25000, "first consumer did not receive both messages");
                assertEquals(java.util.Set.of("m1", "m2"), new java.util.HashSet<>(new ArrayList<>(firstReceived)));
            } finally {
                first.shutdown();
            }

            // The committed offsets (1 per queue) must be persisted to the broker on shutdown.
            waitUntil(() -> brokerOffset(group, topic, 0) == 1L && brokerOffset(group, topic, 1) == 1L,
                    5000, "consumer offset was not committed on shutdown");
            producer.send(message(topic, "TagA", "m3"));

            DefaultMQPushConsumer second = newConsumer(group);
            second.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_LAST_OFFSET);
            BlockingQueue<String> secondReceived = new LinkedBlockingQueue<>();
            second.subscribe(topic, "*");
            second.registerMessageListener((MessageListenerConcurrently) (messages, context) -> {
                for (MessageExt message : messages) {
                    secondReceived.add(new String(message.getBody(), StandardCharsets.UTF_8));
                }
                return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
            });
            try {
                second.start();
                String value = secondReceived.poll(25, TimeUnit.SECONDS);
                assertEquals("m3", value, "resumed consumer should continue after committed offset");
                assertTrue(secondReceived.poll(1500, TimeUnit.MILLISECONDS) == null,
                        "old messages should not be re-delivered after resume");
            } finally {
                shutdown(second, null);
            }
        } finally {
            producer.shutdown();
        }
    }

    @Test
    void defaultLastOffsetConsumerSkipsMessagesProducedBeforeStart() throws Exception {
        String topic = "mw-topic-last-" + UUID.randomUUID();
        String group = "mw-group-last-" + UUID.randomUUID();
        DefaultMQProducer producer = newProducer();
        DefaultMQPushConsumer consumer = newConsumer(group);
        BlockingQueue<String> received = new LinkedBlockingQueue<>();
        consumer.subscribe(topic, "*");
        consumer.registerMessageListener((MessageListenerConcurrently) (messages, context) -> {
            for (MessageExt message : messages) {
                received.add(new String(message.getBody(), StandardCharsets.UTF_8));
            }
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        });
        try {
            producer.start();
            producer.send(message(topic, "TagA", "before-start"));
            consumer.start();
            Thread.sleep(1500);
            assertTrue(received.poll(1000, TimeUnit.MILLISECONDS) == null,
                    "CONSUME_FROM_LAST_OFFSET consumer should start at the current max offset");

            producer.send(message(topic, "TagA", "after-start"));
            String value = received.poll(20, TimeUnit.SECONDS);
            assertEquals("after-start", value);
        } finally {
            shutdown(consumer, producer);
        }
    }

    @Test
    void orderedConsumerConsumesMessagesAfterQueueLock() throws Exception {
        String topic = "mw-topic-ordered-" + UUID.randomUUID();
        String group = "mw-group-ordered-" + UUID.randomUUID();
        DefaultMQProducer producer = newProducer();
        DefaultMQPushConsumer consumer = newConsumer(group);
        consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
        BlockingQueue<String> received = new LinkedBlockingQueue<>();
        consumer.subscribe(topic, "*");
        consumer.registerMessageListener((MessageListenerOrderly) (messages, context) -> {
            for (MessageExt message : messages) {
                received.add(new String(message.getBody(), StandardCharsets.UTF_8));
            }
            return ConsumeOrderlyStatus.SUCCESS;
        });
        try {
            producer.start();
            consumer.start();
            Thread.sleep(1500);
            for (int i = 0; i < 5; i++) {
                assertEquals(SendStatus.SEND_OK, producer.send(message(topic, "TagA", "ordered-" + i)).getSendStatus());
            }
            List<String> got = new ArrayList<>();
            long deadline = System.currentTimeMillis() + 20000;
            while (got.size() < 5 && System.currentTimeMillis() < deadline) {
                String value = received.poll(500, TimeUnit.MILLISECONDS);
                if (value != null) {
                    got.add(value);
                }
            }
            assertEquals(5, got.size(), "ordered consumer must receive every message after LOCK_BATCH_MQ: " + got);
            assertEquals(java.util.Set.of("ordered-0", "ordered-1", "ordered-2", "ordered-3", "ordered-4"),
                    new java.util.HashSet<>(got));
        } finally {
            shutdown(consumer, producer);
        }
    }

    @Test
    void sql92SubscriptionFiltersMessagesOnBroker() throws Exception {
        String topic = "mw-topic-sql92-" + UUID.randomUUID();
        String group = "mw-group-sql92-" + UUID.randomUUID();
        DefaultMQProducer producer = newProducer();
        producer.start();
        try {
            producer.send(withProperty(topic, "TagA", "in-range-1", "a", "1"));
            producer.send(withProperty(topic, "TagA", "out-of-range-9", "a", "9"));
            producer.send(withProperty(topic, "TagA", "in-range-2", "a", "2"));
            producer.send(withProperty(topic, "TagA", "out-of-range-5", "a", "5"));
        } finally {
            producer.shutdown();
        }

        DefaultMQPushConsumer consumer = newConsumer(group);
        consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
        BlockingQueue<String> received = new LinkedBlockingQueue<>();
        consumer.subscribe(topic, MessageSelector.bySql("a between 0 and 3"));
        consumer.registerMessageListener((MessageListenerConcurrently) (messages, context) -> {
            for (MessageExt message : messages) {
                received.add(new String(message.getBody(), StandardCharsets.UTF_8));
            }
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        });
        try {
            consumer.start();
            List<String> got = new ArrayList<>();
            long deadline = System.currentTimeMillis() + 20000;
            while (got.size() < 2 && System.currentTimeMillis() < deadline) {
                String value = received.poll(500, TimeUnit.MILLISECONDS);
                if (value != null) {
                    got.add(value);
                }
            }
            assertEquals(java.util.Set.of("in-range-1", "in-range-2"), new java.util.HashSet<>(got));
            assertTrue(received.poll(1200, TimeUnit.MILLISECONDS) == null,
                    "messages not matching the SQL92 subscription must be filtered by the broker");
        } finally {
            shutdown(consumer, null);
        }
    }

    @Test
    void transactionalMessageIsRejectedAndNeverDelivered() throws Exception {
        String topic = "mw-topic-tx-" + UUID.randomUUID();
        String group = "mw-group-tx-" + UUID.randomUUID();
        DefaultMQPushConsumer consumer = newConsumer(group);
        consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
        BlockingQueue<String> received = new LinkedBlockingQueue<>();
        consumer.subscribe(topic, "*");
        consumer.registerMessageListener((MessageListenerConcurrently) (messages, context) -> {
            for (MessageExt message : messages) {
                received.add(new String(message.getBody(), StandardCharsets.UTF_8));
            }
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        });
        TransactionMQProducer producer = new TransactionMQProducer("mw-tx-producer-" + UUID.randomUUID());
        producer.setNamesrvAddr(NAMESRV);
        producer.setSendMsgTimeout(8000);
        producer.setRetryTimesWhenSendFailed(1);
        producer.setTransactionListener(new TransactionListener() {
            @Override
            public LocalTransactionState executeLocalTransaction(Message msg, Object arg) {
                return LocalTransactionState.UNKNOW;
            }

            @Override
            public LocalTransactionState checkLocalTransaction(MessageExt msg) {
                return LocalTransactionState.UNKNOW;
            }
        });
        try {
            consumer.start();
            producer.start();
            Thread.sleep(1200);
            MQClientException failure = assertThrows(MQClientException.class,
                    () -> producer.sendMessageInTransaction(message(topic, "TagA", "half-message"), null));
            assertTrue(hasMessage(failure, "transaction messages are not supported"),
                    "transaction rejection must be explicit: " + describeCauseChain(failure));
            assertTrue(received.poll(1200, TimeUnit.MILLISECONDS) == null,
                    "a rejected half message must never be delivered");
        } finally {
            try {
                producer.shutdown();
            } catch (RuntimeException ignored) {
            }
            shutdown(consumer, null);
        }
    }

    @Test
    void delayedMessageIsDeliveredAfterDelayLevel() throws Exception {
        String topic = "mw-topic-delay-" + UUID.randomUUID();
        String group = "mw-group-delay-" + UUID.randomUUID();
        DefaultMQProducer producer = newProducer();
        DefaultMQPushConsumer consumer = newConsumer(group);
        consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
        BlockingQueue<String> received = new LinkedBlockingQueue<>();
        consumer.subscribe(topic, "*");
        consumer.registerMessageListener((MessageListenerConcurrently) (messages, context) -> {
            for (MessageExt message : messages) {
                received.add(new String(message.getBody(), StandardCharsets.UTF_8));
            }
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        });
        try {
            producer.start();
            consumer.start();
            Thread.sleep(1500);
            Message delayed = message(topic, "TagA", "delayed-by-level-1");
            delayed.setDelayTimeLevel(1);
            long sentAt = System.currentTimeMillis();
            assertEquals(SendStatus.SEND_OK, producer.send(delayed).getSendStatus());
            assertTrue(received.poll(400, TimeUnit.MILLISECONDS) == null,
                    "delay level 1 (1000 ms) must not deliver immediately");
            String value = received.poll(10, TimeUnit.SECONDS);
            long elapsed = System.currentTimeMillis() - sentAt;
            assertEquals("delayed-by-level-1", value);
            assertTrue(elapsed >= 800, "delayed message arrived too early: " + elapsed + " ms");
        } finally {
            shutdown(consumer, producer);
        }
    }

    @Test
    void managementApiListsAndDeletesMessagesAndClearsConsumerOffsets() throws Exception {
        String topic = "mw-admin-" + UUID.randomUUID();
        String group = "mw-admin-group-" + UUID.randomUUID();
        DefaultMQProducer producer = newProducer();
        DefaultMQPushConsumer consumer = newConsumer(group);
        consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
        BlockingQueue<MessageExt> received = new LinkedBlockingQueue<>();
        consumer.subscribe(topic, "*");
        consumer.registerMessageListener((MessageListenerConcurrently) (messages, context) -> {
            received.addAll(messages);
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        });
        ObjectMapper mapper = new ObjectMapper();
        int indexPort = Integer.parseInt(environment.getProperty("local.server.port"));
        try {
            producer.start();
            consumer.start();
            Thread.sleep(1200);
            Message first = message(topic, "TagA", "one");
            first.setKeys("key-1");
            first.putUserProperty("foo", "bar");
            assertEquals(SendStatus.SEND_OK,
                    producer.send(first, (queues, msg, arg) -> queues.stream()
                            .filter(q -> q.getQueueId() == 0).findFirst().orElse(queues.get(0)), 0)
                            .getSendStatus());
            assertEquals(SendStatus.SEND_OK,
                    producer.send(message(topic, "TagB", "two"),
                            (queues, msg, arg) -> queues.stream()
                                    .filter(q -> q.getQueueId() == 0).findFirst().orElse(queues.get(0)), 0)
                            .getSendStatus());
            MessageExt gotOne = received.poll(5, TimeUnit.SECONDS);
            MessageExt gotTwo = received.poll(5, TimeUnit.SECONDS);
            assertNotNull(gotOne, "first message was not consumed");
            assertNotNull(gotTwo, "second message was not consumed");
            Thread.sleep(500);
            consumer.shutdown();
            waitUntil(() -> brokerOffset(group, topic, 0) >= 2, 5000,
                    "consumer offset was not committed for queue 0");

            JsonNode topics = mapper.readTree(get(indexPort, "/api/plugins/rocketmq-remoting/topics").body());
            JsonNode topicNode = null;
            for (JsonNode candidate : topics) {
                if (topic.equals(candidate.get("topic").asString())) {
                    topicNode = candidate;
                }
            }
            assertNotNull(topicNode, topics.toString());
            assertEquals(2, topicNode.get("queueNums").asInt());
            assertTrue(topicNode.get("messageCount").asInt() >= 2);
            JsonNode queue0 = topicNode.get("queues").get(0);
            assertEquals(0, queue0.get("queueId").asInt());
            assertTrue(queue0.get("messageCount").asInt() >= 2);

            JsonNode messages = mapper.readTree(get(indexPort,
                    "/api/plugins/rocketmq-remoting/messages?topic=" + topic + "&queueId=0&limit=10").body());
            assertTrue(messages.size() >= 2, messages.toString());
            JsonNode storedOne = messages.get(0);
            assertEquals("one", storedOne.get("body").asString());
            assertEquals("TagA", storedOne.get("tags").asString());
            assertEquals("key-1", storedOne.get("keys").asString());
            assertEquals("bar", storedOne.get("properties").get("foo").asString());
            assertEquals(Base64.getEncoder().encodeToString("one".getBytes(StandardCharsets.UTF_8)),
                    storedOne.get("bodyBase64").asString());
            assertEquals(3, storedOne.get("bodySize").asInt());
            assertNotNull(storedOne.get("msgId").asString());
            assertTrue(storedOne.get("bornTimestamp").asLong() > 0);
            assertTrue(storedOne.get("queueOffset").asLong() >= 0);
            JsonNode two = messages.get(1);
            assertEquals("two", two.get("body").asString());
            assertEquals("TagB", two.get("tags").asString());

            HttpResponse<String> badQueue = get(indexPort,
                    "/api/plugins/rocketmq-remoting/messages?topic=" + topic + "&queueId=9");
            assertEquals(400, badQueue.statusCode(), badQueue.body());
            assertEquals("bad_request", mapper.readTree(badQueue.body()).get("code").asString());
            HttpResponse<String> missingTopic = get(indexPort,
                    "/api/plugins/rocketmq-remoting/messages");
            assertEquals(400, missingTopic.statusCode(), missingTopic.body());
            assertEquals("bad_request", mapper.readTree(missingTopic.body()).get("code").asString());

            // Delete one queue: messages cleared, offsets reset, topic registration remains
            HttpResponse<String> deleteQueue = delete(indexPort,
                    "/api/plugins/rocketmq-remoting/topics/" + topic + "/messages?queueId=0");
            assertEquals(200, deleteQueue.statusCode(), deleteQueue.body());
            JsonNode deleteQueueBody = mapper.readTree(deleteQueue.body());
            assertTrue(deleteQueueBody.get("deleted").asInt() >= 2);
            assertEquals(0, deleteQueueBody.get("queueId").asInt());
            assertTrue(deleteQueueBody.get("clearedOffsets").asInt() >= 1);
            assertEquals(0, mapper.readTree(get(indexPort,
                    "/api/plugins/rocketmq-remoting/messages?topic=" + topic + "&queueId=0").body()).size());
            assertEquals(-1L, brokerOffset(group, topic, 0));

            // Delete all queues: clears further messages and offsets; unknown topic is idempotent
            assertEquals(SendStatus.SEND_OK,
                    producer.send(message(topic, "TagA", "three"),
                            (queues, msg, arg) -> queues.stream()
                                    .filter(q -> q.getQueueId() == 0).findFirst().orElse(queues.get(0)), 0)
                            .getSendStatus());
            HttpResponse<String> deleteAll = delete(indexPort,
                    "/api/plugins/rocketmq-remoting/topics/" + topic + "/messages");
            assertEquals(200, deleteAll.statusCode(), deleteAll.body());
            JsonNode deleteAllBody = mapper.readTree(deleteAll.body());
            assertTrue(deleteAllBody.get("deleted").asInt() >= 1);
            assertTrue(deleteAllBody.get("queueId").isNull());
            assertEquals(0, mapper.readTree(get(indexPort,
                    "/api/plugins/rocketmq-remoting/messages?topic=" + topic).body()).size());
            assertEquals(-1L, brokerOffset(group, topic, 0));
            HttpResponse<String> deleteUnknown = delete(indexPort,
                    "/api/plugins/rocketmq-remoting/topics/unknown-" + UUID.randomUUID() + "/messages");
            assertEquals(200, deleteUnknown.statusCode(), deleteUnknown.body());
            assertEquals(0, mapper.readTree(deleteUnknown.body()).get("deleted").asInt());
            HttpResponse<String> deleteRetry = delete(indexPort,
                    "/api/plugins/rocketmq-remoting/topics/%25RETRY%25simple-consumer/messages");
            assertEquals(200, deleteRetry.statusCode(), deleteRetry.body());
            JsonNode deleteRetryBody = mapper.readTree(deleteRetry.body());
            assertEquals("%RETRY%simple-consumer", deleteRetryBody.get("topic").asString());
            assertEquals(0, deleteRetryBody.get("deleted").asInt());

            JsonNode openapi = mapper.readTree(get(indexPort, "/api/openapi.json").body());
            JsonNode schemas = openapi.get("components").get("schemas");
            assertNotNull(schemas.get("ErrorResponse"));
            assertNotNull(schemas.get("RocketmqTopicSummary"));
            assertNotNull(schemas.get("RocketmqMessageSummary"));
            JsonNode messagesOp = openapi.get("paths")
                    .get("/api/plugins/rocketmq-remoting/messages").get("get");
            assertEquals("#/components/schemas/RocketmqMessageSummary",
                    messagesOp.get("responses").get("200").get("content").get("application/json")
                            .get("schema").get("items").get("$ref").asString());
            assertEquals("#/components/schemas/ErrorResponse",
                    messagesOp.get("responses").get("400").get("content").get("application/json")
                            .get("schema").get("$ref").asString());
            String llms = get(indexPort, "/llms.txt").body();
            assertTrue(llms.contains("DELETE /api/plugins/rocketmq-remoting/topics/{topic}/messages"));
            assertTrue(llms.contains("GET /api/plugins/rocketmq-remoting/topics"));
            assertTrue(llms.contains("%RETRY%<consumerGroup>"), llms);
            assertTrue(llms.contains("%25RETRY%25simple-consumer/messages"), llms);
            JsonNode manifest = mapper.readTree(get(indexPort, "/api/manifest").body());
            assertTrue(manifest.get("managementNotes").get("rocketmq-remoting").toString()
                    .contains("%RETRY%<consumerGroup>"), manifest.get("managementNotes").toString());
        } finally {
            shutdown(consumer, producer);
        }
    }

    private HttpResponse<String> get(int port, String path) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
                .timeout(Duration.ofSeconds(5)).GET().build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> delete(int port, String path) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
                .timeout(Duration.ofSeconds(5)).DELETE().build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private static DefaultMQProducer newProducer() throws Exception {
        DefaultMQProducer producer = new DefaultMQProducer("mw-producer-" + UUID.randomUUID());
        producer.setNamesrvAddr(NAMESRV);
        producer.setSendMsgTimeout(8000);
        producer.setRetryTimesWhenSendFailed(1);
        return producer;
    }

    private static DefaultMQPushConsumer newConsumer(String group) throws Exception {
        DefaultMQPushConsumer consumer = new DefaultMQPushConsumer(group);
        consumer.setNamesrvAddr(NAMESRV);
        consumer.setConsumeMessageBatchMaxSize(1);
        consumer.setPullBatchSize(1);
        return consumer;
    }

    private static Message message(String topic, String tag, String body) {
        return new Message(topic, tag, body.getBytes(StandardCharsets.UTF_8));
    }

    private static Message withProperty(String topic, String tag, String body, String key, String value) {
        Message message = message(topic, tag, body);
        message.putUserProperty(key, value);
        return message;
    }

    private static boolean hasMessage(Throwable throwable, String expected) {
        Throwable current = throwable;
        while (current != null) {
            if (current.getMessage() != null && current.getMessage().contains(expected)) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    private static String describeCauseChain(Throwable throwable) {
        StringBuilder sb = new StringBuilder();
        Throwable current = throwable;
        while (current != null) {
            if (sb.length() > 0) {
                sb.append(" <- ");
            }
            sb.append(current.getClass().getSimpleName()).append(": ").append(current.getMessage());
            current = current.getCause();
        }
        return sb.toString();
    }

    private static void shutdown(DefaultMQPushConsumer consumer, DefaultMQProducer producer) {
        if (consumer != null) {
            try {
                consumer.shutdown();
            } catch (RuntimeException ignored) {
            }
        }
        if (producer != null) {
            try {
                producer.shutdown();
            } catch (RuntimeException ignored) {
            }
        }
    }

    private long brokerOffset(String group, String topic, int queueId) {
        Long offset = plugin.server().broker().committedOffset(group, topic, queueId);
        return offset == null ? -1 : offset;
    }

    private static void waitUntil(BooleanSupplier condition, long timeoutMs, String message) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(100);
        }
        if (!condition.getAsBoolean()) {
            throw new AssertionError(message);
        }
    }
}
