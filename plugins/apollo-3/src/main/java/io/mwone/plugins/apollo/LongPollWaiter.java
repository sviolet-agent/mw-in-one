package io.mwone.plugins.apollo;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Consumer;

/**
 * A client waiting in {@code /notifications/v2}. The store completes it when any watched
 * namespace gets a release newer than the notification id reported by the client.
 */
public final class LongPollWaiter {

    private final String appId;
    private final String cluster;
    private final Map<String, Long> requested;
    private final Consumer<java.util.List<ApolloNotification>> completer;

    public LongPollWaiter(String appId, String cluster, Map<String, Long> requested,
            Consumer<java.util.List<ApolloNotification>> completer) {
        this.appId = appId;
        this.cluster = cluster;
        this.requested = new LinkedHashMap<>(requested);
        this.completer = completer;
    }

    String appId() {
        return appId;
    }

    String cluster() {
        return cluster;
    }

    Map<String, Long> requested() {
        return requested;
    }

    void complete(java.util.List<ApolloNotification> notifications) {
        completer.accept(notifications);
    }
}