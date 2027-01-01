package io.mwone.plugins.apollo;

/**
 * One entry of the Apollo long-polling response.
 */
public record ApolloNotification(String namespaceName, long notificationId) {
}