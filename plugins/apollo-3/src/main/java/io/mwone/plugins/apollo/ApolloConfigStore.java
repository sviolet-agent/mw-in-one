package io.mwone.plugins.apollo;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * In-memory Apollo configuration store shared by every Config Service / Admin Service port.
 * Publishing a config bumps a monotonically increasing notification id and wakes up matching
 * {@code /notifications/v2} long-poll waiters.
 */
public class ApolloConfigStore {

    public static final String DEFAULT_CLUSTER = "default";
    private static final int MAX_CONTENT_LENGTH = 2 * 1024 * 1024;
    private static final String TOKEN_PATTERN = "[A-Za-z0-9._-]+";

    private final Object monitor = new Object();
    private final Map<String, StoredConfig> configs = new LinkedHashMap<>();
    private final Set<LongPollWaiter> waiters = new LinkedHashSet<>();
    private long sequence;

    /**
     * Immutable published config.
     */
    public record StoredConfig(
            String appId,
            String cluster,
            String namespace,
            ConfigFormat format,
            String content,
            String releaseKey,
            long releaseId,
            long updatedAt) {
    }

    /**
     * Publishes (creates or replaces) a config and notifies matching long-poll waiters.
     */
    public StoredConfig publish(String appId, String cluster, String namespace, String content) {
        String a = requireToken(appId, "appId");
        String c = requireToken(cluster, "cluster");
        String n = canonicalNamespace(namespace);
        String text = content == null ? "" : content;
        if (text.length() > MAX_CONTENT_LENGTH) {
            throw new IllegalArgumentException("配置内容超过 2MB 上限");
        }
        ConfigFormat format = ConfigFormat.fromNamespace(n);
        List<LongPollWaiter> completedWaiters = new ArrayList<>();
        List<List<ApolloNotification>> completedNotifications = new ArrayList<>();
        StoredConfig stored;
        synchronized (monitor) {
            long id = ++sequence;
            long now = System.currentTimeMillis();
            String releaseKey = now + "-" + sha256Hex(text).substring(0, 16) + "-" + id;
            stored = new StoredConfig(a, c, n, format, text, releaseKey, id, now);
            configs.put(key(a, c, n), stored);
            collectWaitersLocked(a, c, n, completedWaiters, completedNotifications);
        }
        dispatch(completedWaiters, completedNotifications);
        return stored;
    }

    /**
     * All configs sorted by appId / cluster / namespace.
     */
    public List<StoredConfig> list() {
        synchronized (monitor) {
            List<StoredConfig> result = new ArrayList<>(configs.values());
            result.sort(Comparator.comparing(StoredConfig::appId)
                    .thenComparing(StoredConfig::cluster)
                    .thenComparing(StoredConfig::namespace));
            return List.copyOf(result);
        }
    }

    /**
     * Exact lookup used by the management API (no cluster fallback).
     */
    public StoredConfig findExact(String appId, String cluster, String namespace) {
        String a = requireToken(appId, "appId");
        String c = requireToken(cluster, "cluster");
        String n = canonicalNamespace(namespace);
        synchronized (monitor) {
            return configs.get(key(a, c, n));
        }
    }

    /**
     * Client lookup: exact cluster first, then the {@code default} cluster (Apollo fallback).
     */
    public StoredConfig findForClient(String appId, String cluster, String namespace) {
        String a = requireToken(appId, "appId");
        String c = requireToken(cluster, "cluster");
        String n = canonicalNamespace(namespace);
        synchronized (monitor) {
            StoredConfig exact = configs.get(key(a, c, n));
            if (exact != null) {
                return exact;
            }
            if (!DEFAULT_CLUSTER.equals(c)) {
                return configs.get(key(a, DEFAULT_CLUSTER, n));
            }
            return null;
        }
    }

    /**
     * Registers a long-poll waiter. Returns an immediate non-empty notification list if the
     * client is already behind; otherwise returns {@code null} and keeps the waiter registered.
     */
    public List<ApolloNotification> register(LongPollWaiter waiter) {
        synchronized (monitor) {
            List<ApolloNotification> immediate = buildNotificationsLocked(waiter);
            if (!immediate.isEmpty()) {
                return immediate;
            }
            waiters.add(waiter);
            return null;
        }
    }

    public void remove(LongPollWaiter waiter) {
        synchronized (monitor) {
            waiters.remove(waiter);
        }
    }

    private void collectWaitersLocked(String appId, String cluster, String canonicalNamespace,
            List<LongPollWaiter> completedWaiters, List<List<ApolloNotification>> completedNotifications) {
        Iterator<LongPollWaiter> iterator = waiters.iterator();
        while (iterator.hasNext()) {
            LongPollWaiter waiter = iterator.next();
            if (!waiter.appId().equals(appId) || !waiter.requested().containsKey(canonicalNamespace)) {
                continue;
            }
            boolean clusterMatches = waiter.cluster().equals(cluster)
                    || (DEFAULT_CLUSTER.equals(cluster) && !DEFAULT_CLUSTER.equals(waiter.cluster()));
            if (!clusterMatches) {
                continue;
            }
            List<ApolloNotification> notifications = buildNotificationsLocked(waiter);
            if (!notifications.isEmpty()) {
                iterator.remove();
                completedWaiters.add(waiter);
                completedNotifications.add(notifications);
            }
        }
    }

    private List<ApolloNotification> buildNotificationsLocked(LongPollWaiter waiter) {
        List<ApolloNotification> notifications = new ArrayList<>();
        for (Map.Entry<String, Long> entry : waiter.requested().entrySet()) {
            long latest = latestNotificationIdLocked(waiter.appId(), waiter.cluster(), entry.getKey());
            long clientId = entry.getValue() == null ? -1L : entry.getValue();
            if (latest > clientId) {
                notifications.add(new ApolloNotification(entry.getKey(), latest));
            }
        }
        return notifications;
    }

    private long latestNotificationIdLocked(String appId, String cluster, String canonicalNamespace) {
        long latest = -1L;
        StoredConfig exact = configs.get(key(appId, cluster, canonicalNamespace));
        if (exact != null) {
            latest = exact.releaseId();
        }
        if (!DEFAULT_CLUSTER.equals(cluster)) {
            StoredConfig fallback = configs.get(key(appId, DEFAULT_CLUSTER, canonicalNamespace));
            if (fallback != null) {
                latest = Math.max(latest, fallback.releaseId());
            }
        }
        return latest;
    }

    private static void dispatch(List<LongPollWaiter> completedWaiters,
            List<List<ApolloNotification>> completedNotifications) {
        for (int i = 0; i < completedWaiters.size(); i++) {
            try {
                completedWaiters.get(i).complete(completedNotifications.get(i));
            } catch (RuntimeException ignored) {
                // A completed waiter whose client already disconnected must not break the publish.
            }
        }
    }

    /**
     * Canonical namespace: strips a trailing {@code .properties} suffix (Apollo treats
     * {@code application} and {@code application.properties} as the same namespace).
     */
    public static String canonicalNamespace(String namespace) {
        if (namespace == null) {
            throw new IllegalArgumentException("namespace 不能为空");
        }
        String value = namespace.trim();
        if (value.length() > 128) {
            throw new IllegalArgumentException("namespace 过长（最多 128 字符）");
        }
        String lower = value.toLowerCase(Locale.ROOT);
        if (lower.endsWith(".properties")) {
            value = value.substring(0, value.length() - ".properties".length());
        }
        if (value.isEmpty()) {
            throw new IllegalArgumentException("namespace 不能为空");
        }
        if (!value.matches(TOKEN_PATTERN)) {
            throw new IllegalArgumentException("namespace 只能包含字母、数字、点、下划线和中划线: " + namespace);
        }
        return value;
    }

    private static String requireToken(String value, String field) {
        if (value == null) {
            throw new IllegalArgumentException(field + " 不能为空");
        }
        String trimmed = value.trim();
        if (trimmed.isEmpty() || trimmed.length() > 128 || !trimmed.matches(TOKEN_PATTERN)) {
            throw new IllegalArgumentException(field + " 只能包含字母、数字、点、下划线和中划线，且不超过 128 字符: " + value);
        }
        return trimmed;
    }

    private static String key(String appId, String cluster, String namespace) {
        return appId + '\u0000' + cluster + '\u0000' + namespace;
    }

    private static String sha256Hex(String text) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8));
            StringBuilder sb = new StringBuilder(digest.length * 2);
            for (byte b : digest) {
                sb.append(Character.forDigit((b >> 4) & 0xF, 16)).append(Character.forDigit(b & 0xF, 16));
            }
            return sb.toString();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is not available", e);
        }
    }

    /**
     * Parses a Java-style properties text into an ordered map (comments, separators,
     * continuations and backslash escapes are supported).
     */
    public static Map<String, String> parseProperties(String content) {
        Map<String, String> result = new LinkedHashMap<>();
        if (content == null || content.isEmpty()) {
            return result;
        }
        String normalized = content.replace("\r\n", "\n").replace('\r', '\n');
        String[] physical = normalized.split("\n", -1);
        StringBuilder logical = new StringBuilder();
        for (String rawLine : physical) {
            String line;
            if (logical.length() == 0) {
                line = rawLine.stripLeading();
                if (line.isEmpty() || line.startsWith("#") || line.startsWith("!")) {
                    continue;
                }
            } else {
                line = rawLine.stripLeading();
            }
            int trailingBackslashes = 0;
            for (int i = line.length() - 1; i >= 0 && line.charAt(i) == '\\'; i--) {
                trailingBackslashes++;
            }
            if (trailingBackslashes % 2 == 1) {
                logical.append(line, 0, line.length() - 1);
            } else {
                logical.append(line);
                parsePropertyLine(logical.toString(), result);
                logical.setLength(0);
            }
        }
        if (logical.length() > 0) {
            parsePropertyLine(logical.toString(), result);
        }
        return result;
    }

    private static void parsePropertyLine(String line, Map<String, String> out) {
        if (line.isEmpty()) {
            return;
        }
        int keyEnd = line.length();
        boolean escaped = false;
        for (int i = 0; i < line.length(); i++) {
            char c = line.charAt(i);
            if (escaped) {
                escaped = false;
                continue;
            }
            if (c == '\\') {
                escaped = true;
                continue;
            }
            if (c == '=' || c == ':' || Character.isWhitespace(c)) {
                keyEnd = i;
                break;
            }
        }
        int valueStart = keyEnd;
        while (valueStart < line.length() && Character.isWhitespace(line.charAt(valueStart))) {
            valueStart++;
        }
        if (valueStart < line.length() && (line.charAt(valueStart) == '=' || line.charAt(valueStart) == ':')) {
            valueStart++;
            while (valueStart < line.length() && Character.isWhitespace(line.charAt(valueStart))) {
                valueStart++;
            }
        }
        String key = unescape(line.substring(0, keyEnd).strip());
        String value = unescape(line.substring(valueStart).strip());
        if (!key.isEmpty()) {
            out.put(key, value);
        }
    }

    private static String unescape(String value) {
        if (value.indexOf('\\') < 0) {
            return value;
        }
        StringBuilder sb = new StringBuilder(value.length());
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c != '\\' || i == value.length() - 1) {
                sb.append(c);
                continue;
            }
            char next = value.charAt(++i);
            switch (next) {
                case 't' -> sb.append('\t');
                case 'n' -> sb.append('\n');
                case 'r' -> sb.append('\r');
                case 'f' -> sb.append('\f');
                case 'u' -> {
                    if (i + 4 < value.length()) {
                        String hex = value.substring(i + 1, i + 5);
                        try {
                            sb.append((char) Integer.parseInt(hex, 16));
                            i += 4;
                        } catch (NumberFormatException e) {
                            sb.append('u');
                        }
                    } else {
                        sb.append('u');
                    }
                }
                default -> sb.append(next);
            }
        }
        return sb.toString();
    }
}