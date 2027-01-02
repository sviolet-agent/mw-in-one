package io.mwone.plugins.rocketmq.grpc;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.apache.rocketmq.client.apis.ClientConfiguration;
import org.apache.rocketmq.client.apis.ClientException;
import org.apache.rocketmq.client.apis.ClientServiceProvider;
import org.apache.rocketmq.client.apis.consumer.ConsumeResult;
import org.apache.rocketmq.client.apis.consumer.FilterExpression;
import org.apache.rocketmq.client.apis.consumer.PushConsumer;
import org.apache.rocketmq.client.apis.consumer.SimpleConsumer;
import org.apache.rocketmq.client.apis.message.Message;
import org.apache.rocketmq.client.apis.message.MessageView;
import org.apache.rocketmq.client.apis.producer.Producer;
import org.apache.rocketmq.client.apis.producer.SendReceipt;
import org.apache.rocketmq.client.apis.producer.Transaction;
import org.apache.rocketmq.client.apis.producer.TransactionResolution;

/**
 * Standalone official-client runner executed in a child JVM by {@link RocketmqGrpcClientsTest}.
 * It only uses the public APIs of {@code rocketmq-client-java} so the shaded client jar can be
 * placed on a classpath without the unshaded server protocol jar.
 */
public final class RocketmqGrpcClientRunner {

    private RocketmqGrpcClientRunner() {
    }

    public static void main(String[] args) {
        if (args.length < 4) {
            System.err.println("usage: mode endpoint topic group");
            System.exit(2);
            return;
        }
        String mode = args[0];
        String endpoint = args[1];
        String topic = args[2];
        String group = args[3];
        try {
            switch (mode) {
                case "producer-push" -> producerAndPush(endpoint, topic, group);
                case "simple" -> simpleReceiveAck(endpoint, topic, group);
                case "delay" -> delayedDelivery(endpoint, topic, group);
                case "unsupported-types" -> unsupportedMessageTypes(endpoint, topic);
                default -> throw new IllegalArgumentException("unknown runner mode: " + mode);
            }
            System.out.println("RUNNER_OK");
            System.out.flush();
        } catch (Throwable t) {
            t.printStackTrace(System.err);
            System.err.flush();
            System.exit(1);
        }
    }

    private static ClientConfiguration configuration(String endpoint) {
        return ClientConfiguration.newBuilder()
                .setEndpoints(endpoint)
                .enableSsl(false)
                .setRequestTimeout(java.time.Duration.ofSeconds(3))
                .build();
    }

    private static void producerAndPush(String endpoint, String topic, String group) throws Exception {
        ClientServiceProvider provider = ClientServiceProvider.loadService();
        ClientConfiguration config = configuration(endpoint);
        Producer producer = provider.newProducerBuilder().setClientConfiguration(config).setTopics(topic).build();
        PushConsumer consumer = null;
        try {
            record Seen(String body, String tag, String color) {
            }
            List<Seen> seen = new CopyOnWriteArrayList<>();
            consumer = provider.newPushConsumerBuilder()
                    .setClientConfiguration(config)
                    .setConsumerGroup(group)
                    .setSubscriptionExpressions(Map.of(topic, new FilterExpression("TagA || TagC")))
                    .setMessageListener(view -> {
                        String body = bodyString(view);
                        String tag = view.getTag().orElse("");
                        String color = view.getProperties().get("color");
                        seen.add(new Seen(body, tag, color));
                        return ConsumeResult.SUCCESS;
                    })
                    .build();
            Thread.sleep(1500);
            SendReceipt first = producer.send(provider.newMessageBuilder()
                    .setTopic(topic).setTag("TagA").setBody("one".getBytes(java.nio.charset.StandardCharsets.UTF_8))
                    .addProperty("color", "blue").build());
            check(first.getMessageId() != null && !first.getMessageId().toString().isBlank(),
                    "send receipt must contain a messageId");
            producer.send(provider.newMessageBuilder().setTopic(topic).setTag("TagB")
                    .setBody("skip".getBytes(java.nio.charset.StandardCharsets.UTF_8)).build());
            producer.send(provider.newMessageBuilder().setTopic(topic).setTag("TagC")
                    .setBody("two".getBytes(java.nio.charset.StandardCharsets.UTF_8)).build());
            waitUntil(() -> seen.size() >= 2, 15000, "push consumer did not receive both matching messages");
            Thread.sleep(700);
            check(seen.size() == 2, "expected exactly 2 matching messages but got " + seen);
            Set<String> bodies = new HashSet<>();
            Set<String> tags = new HashSet<>();
            for (Seen entry : seen) {
                bodies.add(entry.body());
                tags.add(entry.tag());
                if ("one".equals(entry.body())) {
                    check("blue".equals(entry.color()), "user property color was not preserved: " + entry);
                }
            }
            check(bodies.equals(Set.of("one", "two")), "unexpected message bodies: " + bodies);
            check(tags.equals(Set.of("TagA", "TagC")), "unexpected tags (TagB should be filtered): " + tags);
        } finally {
            closeQuietly(consumer);
            closeQuietly(producer);
        }
    }

    private static void simpleReceiveAck(String endpoint, String topic, String group) throws Exception {
        ClientServiceProvider provider = ClientServiceProvider.loadService();
        ClientConfiguration config = configuration(endpoint);
        Producer producer = provider.newProducerBuilder().setClientConfiguration(config).setTopics(topic).build();
        SimpleConsumer consumer = null;
        try {
            producer.send(provider.newMessageBuilder().setTopic(topic).setTag("TagA")
                    .setBody("simple-msg".getBytes(java.nio.charset.StandardCharsets.UTF_8))
                    .addProperty("k", "v").build());
            consumer = provider.newSimpleConsumerBuilder()
                    .setClientConfiguration(config)
                    .setConsumerGroup(group)
                    .setSubscriptionExpressions(Map.of(topic, new FilterExpression("*")))
                    .setAwaitDuration(java.time.Duration.ofSeconds(1))
                    .build();

            MessageView view = null;
            long deadline = System.currentTimeMillis() + 12000;
            while (view == null && System.currentTimeMillis() < deadline) {
                List<MessageView> received = consumer.receive(10, java.time.Duration.ofSeconds(30));
                if (!received.isEmpty()) {
                    view = received.get(0);
                }
            }
            check(view != null, "simple consumer did not receive the message");
            String body = bodyString(view);
            check("simple-msg".equals(body), "unexpected simple consumer body: " + body);
            check("v".equals(view.getProperties().get("k")), "user property k missing");
            check("TagA".equals(view.getTag().orElse("")), "unexpected tag: " + view.getTag());

            // The lease is still active: a second receive must not return the same message.
            List<MessageView> duplicate = receiveAtMost(consumer, 2);
            check(duplicate.isEmpty(), "message was redelivered before ACK: " + duplicate);

            consumer.changeInvisibleDuration(view, java.time.Duration.ofSeconds(20));
            consumer.ack(view);

            List<MessageView> afterAck = receiveAtMost(consumer, 2);
            check(afterAck.isEmpty(), "message was redelivered after ACK: " + afterAck);
        } finally {
            closeQuietly(consumer);
            closeQuietly(producer);
        }
    }

    private static List<MessageView> receiveAtMost(SimpleConsumer consumer, int attempts) throws ClientException {
        List<MessageView> all = new ArrayList<>();
        for (int i = 0; i < attempts; i++) {
            List<MessageView> received = consumer.receive(10, java.time.Duration.ofSeconds(30));
            all.addAll(received);
        }
        return all;
    }

    private static void delayedDelivery(String endpoint, String topic, String group) throws Exception {
        ClientServiceProvider provider = ClientServiceProvider.loadService();
        ClientConfiguration config = configuration(endpoint);
        Producer producer = provider.newProducerBuilder().setClientConfiguration(config).setTopics(topic).build();
        PushConsumer consumer = null;
        try {
            List<Long> receivedAt = new CopyOnWriteArrayList<>();
            consumer = provider.newPushConsumerBuilder()
                    .setClientConfiguration(config)
                    .setConsumerGroup(group)
                    .setSubscriptionExpressions(Map.of(topic, new FilterExpression("*")))
                    .setMessageListener(view -> {
                        receivedAt.add(System.currentTimeMillis());
                        return ConsumeResult.SUCCESS;
                    })
                    .build();
            Thread.sleep(1500);
            long deliveryAt = System.currentTimeMillis() + 1800;
            producer.send(provider.newMessageBuilder().setTopic(topic).setTag("TagA")
                    .setBody("delayed".getBytes(java.nio.charset.StandardCharsets.UTF_8))
                    .setDeliveryTimestamp(deliveryAt).build());
            Thread.sleep(700);
            check(receivedAt.isEmpty(), "delayed message was delivered immediately");
            waitUntil(() -> !receivedAt.isEmpty(), 10000, "delayed message was not delivered after its timestamp");
            check(receivedAt.get(0) + 100 >= deliveryAt,
                    "message received before delivery timestamp: received=" + receivedAt.get(0)
                            + " expected>=" + deliveryAt);
        } finally {
            closeQuietly(consumer);
            closeQuietly(producer);
        }
    }

    private static void unsupportedMessageTypes(String endpoint, String topic) throws Exception {
        ClientServiceProvider provider = ClientServiceProvider.loadService();
        ClientConfiguration config = configuration(endpoint);
        Producer producer = provider.newProducerBuilder()
                .setClientConfiguration(config)
                .setTopics(topic)
                .setTransactionChecker(view -> TransactionResolution.COMMIT)
                .build();
        try {
            Transaction transaction = producer.beginTransaction();
            boolean txRejected = false;
            try {
                producer.send(provider.newMessageBuilder().setTopic(topic)
                        .setBody("tx".getBytes(java.nio.charset.StandardCharsets.UTF_8)).build(), transaction);
            } catch (Throwable t) {
                txRejected = containsMessage(t, "transaction messages are not supported");
            }
            check(txRejected, "transaction send should be rejected with NOT_IMPLEMENTED");

            boolean fifoRejected = false;
            try {
                producer.send(provider.newMessageBuilder().setTopic(topic).setMessageGroup("g1")
                        .setBody("fifo".getBytes(java.nio.charset.StandardCharsets.UTF_8)).build());
            } catch (Throwable t) {
                fifoRejected = containsMessage(t, "FIFO/ordered messages are not supported");
            }
            check(fifoRejected, "FIFO send should be rejected with NOT_IMPLEMENTED");

            boolean priorityRejected = false;
            try {
                producer.send(provider.newMessageBuilder().setTopic(topic).setPriority(1)
                        .setBody("priority".getBytes(java.nio.charset.StandardCharsets.UTF_8)).build());
            } catch (Throwable t) {
                priorityRejected = containsMessage(t, "PRIORITY");
            }
            check(priorityRejected, "priority send should be rejected with NOT_IMPLEMENTED");
        } finally {
            closeQuietly(producer);
        }
    }

    private static boolean containsMessage(Throwable t, String needle) {
        Throwable current = t;
        while (current != null) {
            if (current.getMessage() != null && current.getMessage().contains(needle)) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    private static String bodyString(MessageView view) {
        java.nio.ByteBuffer buffer = view.getBody();
        byte[] bytes = new byte[buffer.remaining()];
        buffer.get(bytes);
        return new String(bytes, java.nio.charset.StandardCharsets.UTF_8);
    }

    private static void check(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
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

    private static void closeQuietly(AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Throwable ignored) {
            // best effort in the child runner
        }
    }
}
