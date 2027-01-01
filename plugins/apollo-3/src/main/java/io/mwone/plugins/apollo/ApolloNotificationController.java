package io.mwone.plugins.apollo;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.context.request.async.DeferredResult;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * Apollo long polling endpoint {@code GET /notifications/v2}. Requests are held as Servlet 3
 * async results (no Tomcat worker thread is tied up); a publish wakes matching waiters
 * immediately, otherwise the request answers 304 after the configured timeout.
 */
@RestController
public class ApolloNotificationController {

    private static final Logger log = LoggerFactory.getLogger(ApolloNotificationController.class);
    private static final MediaType JSON = MediaType.APPLICATION_JSON;

    private final ApolloConfigStore store;
    private final ApolloProperties properties;
    private final ObjectMapper mapper = new ObjectMapper();

    public ApolloNotificationController(ApolloConfigStore store, ApolloProperties properties) {
        this.store = store;
        this.properties = properties;
    }

    @GetMapping(value = "/notifications/v2", produces = MediaType.APPLICATION_JSON_VALUE)
    public DeferredResult<ResponseEntity<?>> pollNotification(
            @RequestParam("appId") String appId,
            @RequestParam("cluster") String cluster,
            @RequestParam("notifications") String notificationsAsString,
            @RequestParam(value = "dataCenter", required = false) String dataCenter,
            @RequestParam(value = "ip", required = false) String clientIp) {
        Map<String, Long> requested;
        try {
            requested = parseNotifications(notificationsAsString);
        } catch (IllegalArgumentException e) {
            DeferredResult<ResponseEntity<?>> bad = new DeferredResult<>();
            bad.setResult(ResponseEntity.badRequest().contentType(JSON).body(Map.of("error", e.getMessage())));
            return bad;
        }
        if (requested.isEmpty()) {
            DeferredResult<ResponseEntity<?>> bad = new DeferredResult<>();
            bad.setResult(ResponseEntity.badRequest().contentType(JSON)
                    .body(Map.of("error", "notifications 不能为空")));
            return bad;
        }

        long timeoutMs = Math.max(100L, Math.min(properties.getLongPollTimeoutMs(), 120_000L));
        DeferredResult<ResponseEntity<?>> deferred = new DeferredResult<>(timeoutMs);
        LongPollWaiter waiter = new LongPollWaiter(appId, cluster, requested,
                notifications -> deferred.setResult(ResponseEntity.ok().contentType(JSON).body(notifications)));
        deferred.onTimeout(() -> {
            store.remove(waiter);
            deferred.setResult(ResponseEntity.status(304).build());
        });
        deferred.onCompletion(() -> store.remove(waiter));

        List<ApolloNotification> immediate;
        try {
            immediate = store.register(waiter);
        } catch (IllegalArgumentException e) {
            deferred.setResult(ResponseEntity.badRequest().contentType(JSON).body(Map.of("error", e.getMessage())));
            return deferred;
        }
        if (immediate != null) {
            deferred.setResult(ResponseEntity.ok().contentType(JSON).body(immediate));
        }
        return deferred;
    }

    private Map<String, Long> parseNotifications(String json) {
        JsonNode root;
        try {
            root = mapper.readTree(json);
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("notifications 不是合法 JSON");
        }
        if (root == null || !root.isArray()) {
            throw new IllegalArgumentException("notifications 必须是数组");
        }
        Map<String, Long> requested = new LinkedHashMap<>();
        for (JsonNode node : root) {
            JsonNode nameNode = node.get("namespaceName");
            if (nameNode == null || !nameNode.isTextual() || nameNode.asString().isBlank()) {
                continue;
            }
            String canonical = ApolloConfigStore.canonicalNamespace(nameNode.asString());
            long id;
            JsonNode idNode = node.path("notificationId");
            if (idNode.isNumber()) {
                id = idNode.asLong(-1L);
            } else if (idNode.isTextual()) {
                try {
                    id = Long.parseLong(idNode.asString().trim());
                } catch (NumberFormatException e) {
                    id = -1L;
                }
            } else {
                id = -1L;
            }
            // If a client repeats the same namespace with different ids, keep the oldest id so
            // the notification is never missed.
            requested.merge(canonical, id, Math::min);
        }
        return requested;
    }
}
