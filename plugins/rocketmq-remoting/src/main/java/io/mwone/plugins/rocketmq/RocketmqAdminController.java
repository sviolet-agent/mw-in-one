package io.mwone.plugins.rocketmq;

import io.mwone.core.plugin.ApiErrors;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Index-port management API for RocketMQ Remoting topic/message inspection and test-isolation cleanup.
 */
@RestController
@RequestMapping("/api/plugins/rocketmq-remoting")
public class RocketmqAdminController {

    private final RocketmqPlugin plugin;

    public RocketmqAdminController(RocketmqPlugin plugin) {
        this.plugin = plugin;
    }

    @GetMapping("/topics")
    public ResponseEntity<?> topics() {
        RocketmqBroker broker = plugin.broker();
        if (broker == null) {
            return serviceUnavailable();
        }
        List<Map<String, Object>> result = new ArrayList<>();
        for (RocketmqBroker.TopicSummary topic : broker.listTopics()) {
            Map<String, Object> view = new LinkedHashMap<>();
            view.put("topic", topic.topic());
            view.put("queueNums", topic.queueNums());
            view.put("messageCount", topic.messageCount());
            List<Map<String, Object>> queues = new ArrayList<>();
            for (RocketmqBroker.QueueSummary queue : topic.queues()) {
                Map<String, Object> q = new LinkedHashMap<>();
                q.put("queueId", queue.queueId());
                q.put("messageCount", queue.messageCount());
                q.put("pendingDelayed", queue.pendingDelayed());
                queues.add(q);
            }
            view.put("queues", queues);
            result.add(view);
        }
        return ResponseEntity.ok(result);
    }

    @GetMapping("/messages")
    public ResponseEntity<?> messages(
            @RequestParam(value = "topic", required = false) String topic,
            @RequestParam(value = "queueId", required = false) Integer queueId,
            @RequestParam(value = "limit", defaultValue = "100") int limit) {
        RocketmqBroker broker = plugin.broker();
        if (broker == null) {
            return serviceUnavailable();
        }
        if (topic == null || topic.isBlank()) {
            return ResponseEntity.badRequest().body(ApiErrors.badRequest("topic is required"));
        }
        try {
            List<Map<String, Object>> result = new ArrayList<>();
            for (RocketmqBroker.MessageSummary message : broker.listMessages(topic, queueId, limit)) {
                Map<String, Object> view = new LinkedHashMap<>();
                view.put("topic", message.topic());
                view.put("queueId", message.queueId());
                view.put("queueOffset", message.queueOffset());
                view.put("commitLogOffset", message.commitLogOffset());
                view.put("msgId", message.msgId());
                view.put("tags", message.tags());
                view.put("keys", message.keys());
                view.put("properties", message.properties());
                view.put("body", message.body());
                view.put("bodyBase64", message.bodyBase64());
                view.put("bodySize", message.bodySize());
                view.put("bornTimestamp", message.bornTimestamp());
                view.put("storeTimestamp", message.storeTimestamp());
                view.put("reconsumeTimes", message.reconsumeTimes());
                result.add(view);
            }
            return ResponseEntity.ok(result);
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(ApiErrors.badRequest(e.getMessage()));
        }
    }

    @DeleteMapping("/topics/{topic}/messages")
    public ResponseEntity<?> deleteMessages(@PathVariable String topic,
            @RequestParam(value = "queueId", required = false) Integer queueId) {
        RocketmqBroker broker = plugin.broker();
        if (broker == null) {
            return serviceUnavailable();
        }
        try {
            RocketmqBroker.DeleteMessagesResult result = broker.deleteMessages(topic, queueId);
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("topic", result.topic());
            body.put("queueId", result.queueId());
            body.put("deleted", result.deleted());
            body.put("clearedOffsets", result.clearedOffsets());
            return ResponseEntity.ok(body);
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(ApiErrors.badRequest(e.getMessage()));
        }
    }

    private static ResponseEntity<Map<String, Object>> serviceUnavailable() {
        return ResponseEntity.status(503).body(
                ApiErrors.body("service_unavailable", "RocketMQ Remoting plugin is not started"));
    }
}