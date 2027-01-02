package io.mwone.plugins.rocketmq;

import io.mwone.core.plugin.ApiSchemas;
import io.mwone.core.plugin.CurlExampleView;
import io.mwone.core.plugin.ManagementApiView;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * AI/CLI management API documentation for the RocketMQ Remoting plugin test-isolation endpoints.
 */
final class RocketmqManagementDocs {

    private RocketmqManagementDocs() {
    }

    static List<ManagementApiView> apis() {
        Map<String, Object> queue = new LinkedHashMap<>();
        queue.put("queueId", 0);
        queue.put("messageCount", 2);
        queue.put("pendingDelayed", 0);
        Map<String, Object> topic = new LinkedHashMap<>();
        topic.put("topic", "demo-topic");
        topic.put("queueNums", 4);
        topic.put("messageCount", 3);
        topic.put("queues", List.of(queue));
        ManagementApiView topics = ManagementApiView.builder("listRocketmqTopics", "GET",
                        "/api/plugins/rocketmq-remoting/topics")
                .summary("List in-memory RocketMQ topics and per-queue message counts")
                .description("Returns topics created by sends or pulls, sorted by topic name, with the configured "
                        + "queue count, per-queue stored message counts and pending delayed message counts. The list "
                        + "also normally includes client-created retry topics such as %RETRY%<consumerGroup> "
                        + "(created/subscribed by push consumers on startup) and other internal topics.")
                .acceptJson()
                .response("200", "Topic array", List.of(topic),
                        ApiSchemas.array(ApiSchemas.ref("RocketmqTopicSummary")))
                .build();
        Map<String, Object> message = new LinkedHashMap<>();
        message.put("topic", "demo-topic");
        message.put("queueId", 0);
        message.put("queueOffset", 0L);
        message.put("commitLogOffset", 0L);
        message.put("msgId", "6D5B8A0E00000001");
        message.put("tags", "TagA");
        message.put("keys", "order-1");
        message.put("properties", new LinkedHashMap<>(Map.of("TAGS", "TagA", "UNIQ_KEY", "6D5B8A0E00000001")));
        message.put("body", "hello");
        message.put("bodyBase64", "aGVsbG8=");
        message.put("bodySize", 5);
        message.put("bornTimestamp", 1767250000000L);
        message.put("storeTimestamp", 1767250000001L);
        message.put("reconsumeTimes", 0);
        ManagementApiView messages = ManagementApiView.builder("listRocketmqMessages", "GET",
                        "/api/plugins/rocketmq-remoting/messages")
                .summary("List stored RocketMQ messages for a topic (optionally one queue)")
                .description("Returns stored messages sorted by queueId then queueOffset, up to limit "
                        + "(default 100, maximum 1000; limit<=0 returns []). Messages still waiting in the delay "
                        + "timer are not listed yet. An unknown topic returns an empty array; omitted queueId "
                        + "iterates all queues; an out-of-range queueId returns 400.")
                .acceptJson()
                .queryParam("topic", true, "RocketMQ topic name", "demo-topic")
                .queryParam("queueId", false, "Optional queue id (0..queue-nums-1)", "0")
                .queryParam("limit", false, "Maximum messages to return (default 100, max 1000)", "100")
                .response("200", "Message array", List.of(message),
                        ApiSchemas.array(ApiSchemas.ref("RocketmqMessageSummary")))
                .response("400", "Missing topic or invalid queueId/limit",
                        errorExample("bad_request", "topic is required"))
                .build();
        Map<String, Object> deleted = new LinkedHashMap<>();
        deleted.put("topic", "demo-topic");
        deleted.put("queueId", null);
        deleted.put("deleted", 3);
        deleted.put("clearedOffsets", 2);
        Map<String, Object> props = new LinkedHashMap<>();
        props.put("topic", ApiSchemas.string());
        props.put("queueId", ApiSchemas.nullable(ApiSchemas.integer("queue id, null when all queues were cleared")));
        props.put("deleted", ApiSchemas.integer("number of removed stored messages"));
        props.put("clearedOffsets", ApiSchemas.integer("number of consumer-group offsets removed for the topic/queue"));
        ManagementApiView delete = ManagementApiView.builder("deleteRocketmqMessages", "DELETE",
                        "/api/plugins/rocketmq-remoting/topics/{topic}/messages")
                .summary("Delete stored messages of a topic (or one queue) for test isolation")
                .description("Clears the stored message queues of topic, or only queueId when supplied, resets "
                        + "the corresponding message offsets to 0, drops pending delayed messages for those queues, "
                        + "releases long-polling pull waiters with PULL_NOT_FOUND and removes consumer-group "
                        + "offsets for the cleared topic/queue so consumers restart from offset 0/their configured "
                        + "start policy. Idempotent: an unknown topic returns deleted=0.")
                .acceptJson()
                .pathParam("topic", "RocketMQ topic name; URL-encode % as %25 for topics such as %RETRY%simple-consumer",
                        "demo-topic")
                .queryParam("queueId", false, "Optional queue id to clear; omit to clear all queues of the topic", "0")
                .response("200", "Deletion result", deleted,
                        ApiSchemas.object(props, "topic", "queueId", "deleted", "clearedOffsets"))
                .response("400", "Missing topic or invalid queueId",
                        errorExample("bad_request", "queueId 9 is out of range [0, 3]"))
                .build();
        return List.of(topics, messages, delete);
    }

    static Map<String, Map<String, Object>> schemas() {
        Map<String, Map<String, Object>> schemas = new LinkedHashMap<>();
        Map<String, Object> queueProps = new LinkedHashMap<>();
        queueProps.put("queueId", ApiSchemas.integer());
        queueProps.put("messageCount", ApiSchemas.integer("stored messages in this queue"));
        queueProps.put("pendingDelayed", ApiSchemas.integer("delayed messages waiting in the timer for this queue"));
        Map<String, Object> topicProps = new LinkedHashMap<>();
        topicProps.put("topic", ApiSchemas.string());
        topicProps.put("queueNums", ApiSchemas.integer());
        topicProps.put("messageCount", ApiSchemas.integer("total stored messages across queues"));
        topicProps.put("queues", ApiSchemas.array(ApiSchemas.object(queueProps, "queueId", "messageCount",
                "pendingDelayed")));
        schemas.put("RocketmqTopicSummary", ApiSchemas.object(topicProps, "topic", "queueNums",
                "messageCount", "queues"));

        Map<String, Object> messageProps = new LinkedHashMap<>();
        messageProps.put("topic", ApiSchemas.string());
        messageProps.put("queueId", ApiSchemas.integer());
        messageProps.put("queueOffset", ApiSchemas.integer("offset in the queue"));
        messageProps.put("commitLogOffset", ApiSchemas.integer("broker commit-log offset"));
        messageProps.put("msgId", ApiSchemas.nullable(ApiSchemas.string("UNIQ_KEY property or generated msgId")));
        messageProps.put("tags", ApiSchemas.nullable(ApiSchemas.string("TAGS property")));
        messageProps.put("keys", ApiSchemas.nullable(ApiSchemas.string("KEYS property")));
        messageProps.put("properties", ApiSchemas.object(new LinkedHashMap<>(), new String[0]));
        messageProps.put("body", ApiSchemas.string("body decoded as UTF-8 (binary may contain replacement chars)"));
        messageProps.put("bodyBase64", ApiSchemas.string("exact body bytes encoded as Base64"));
        messageProps.put("bodySize", ApiSchemas.integer("body length in bytes"));
        messageProps.put("bornTimestamp", ApiSchemas.integer("send time, epoch millis"));
        messageProps.put("storeTimestamp", ApiSchemas.integer("broker store time, epoch millis"));
        messageProps.put("reconsumeTimes", ApiSchemas.integer());
        schemas.put("RocketmqMessageSummary", ApiSchemas.object(messageProps, "topic", "queueId",
                "queueOffset", "commitLogOffset", "msgId", "tags", "keys", "properties", "body",
                "bodyBase64", "bodySize", "bornTimestamp", "storeTimestamp", "reconsumeTimes"));
        return schemas;
    }

    static List<CurlExampleView> examples() {
        return List.of(
                new CurlExampleView("List RocketMQ topics and per-queue counts",
                        "curl -sS '{{indexUrl}}/api/plugins/rocketmq-remoting/topics'"),
                new CurlExampleView("List messages of demo-topic in queue 0 (at most 50)",
                        "curl -sS '{{indexUrl}}/api/plugins/rocketmq-remoting/messages?topic=demo-topic&queueId=0&limit=50'"),
                new CurlExampleView("Clear all stored messages of demo-topic for test isolation",
                        "curl -sS -X DELETE '{{indexUrl}}/api/plugins/rocketmq-remoting/topics/demo-topic/messages'"),
                new CurlExampleView("Clear messages of a %RETRY% consumer-group topic (URL-encode % as %25)",
                        "curl -sS -X DELETE '{{indexUrl}}/api/plugins/rocketmq-remoting/topics/"
                                + "%25RETRY%25simple-consumer/messages'"));
    }

    static List<String> notes() {
        return List.of(
                "The NameServer and Broker share one in-memory broker state, so these index-port endpoints inspect "
                        + "and clear the same topics, messages, delayed timers and consumer offsets used by classic "
                        + "Remoting clients.",
                "Deleting messages leaves the topic itself registered with empty queues. Consumer-group offsets for "
                        + "the cleared topic/queue are removed, so a consumer querying its offset receives "
                        + "QUERY_NOT_FOUND (or 0 with setZeroIfNotFound) and resumes according to its start policy. "
                        + "Messages in the delay timer are dropped without being delivered; long-polling pull waiters "
                        + "are released with PULL_NOT_FOUND. Body bytes are exposed as UTF-8 text plus Base64.",
                "GET /topics may list %RETRY%<consumerGroup> topics created by official push consumers on startup "
                        + "(normal behavior, together with other internal topics). The same list/messages/delete "
                        + "endpoints work on them; URL-encode % as %25 in the path, for example DELETE "
                        + "/api/plugins/rocketmq-remoting/topics/%25RETRY%25simple-consumer/messages.");
    }

    private static Map<String, Object> errorExample(String code, String message) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("code", code);
        body.put("message", message);
        return body;
    }
}
