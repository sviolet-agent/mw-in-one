package io.mwone.plugins.apollo;

import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.io.IOException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * In-memory Apollo configuration store shared by every Config Service / Admin Service port.
 * Publishing a config bumps a monotonically increasing notification id and wakes up matching
 * {@code /notifications/v2} long-poll waiters.
 */
public class ApolloConfigStore {

    public static final String DEFAULT_CLUSTER = "default";
    private static final int MAX_CONTENT_LENGTH = 2 * 1024 * 1024;
    private static final String TOKEN_PATTERN = "[A-Za-z0-9._-]+";
    private static final Logger LOG = LoggerFactory.getLogger(ApolloConfigStore.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final Object monitor = new Object();
    private final Map<String, StoredConfig> configs = new LinkedHashMap<>();
    // Latest notification id per appId/cluster/namespace, including tombstones left by DELETE.
    private final Map<String, Long> notificationIds = new HashMap<>();
    private final Set<LongPollWaiter> waiters = new LinkedHashSet<>();
    private final Path dataDir;
    private final Path storageFile;
    private long sequence;

    /**
     * In-memory only store (tests or when persistence is disabled).
     */
    public ApolloConfigStore() {
        this((Path) null);
    }

    /**
     * File-backed store. Published configs are atomically written to {@code <dataDir>/configs.json}
     * and loaded back when the process starts; a null {@code dataDir} disables persistence.
     */
    public ApolloConfigStore(Path dataDir) {
        this.dataDir = dataDir;
        this.storageFile = dataDir == null ? null : dataDir.resolve("configs.json");
        loadFromDisk();
        if (storageFile != null) {
            LOG.info("Apollo 配置持久化文件: {} (已加载 {} 条配置)", storageFile.toAbsolutePath(), configs.size());
        }
    }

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
        return publish(appId, cluster, namespace, content, null);
    }

    /**
     * Publishes (creates or replaces) a config, optionally overriding the format derived from
     * the namespace suffix, and notifies matching long-poll waiters.
     */
    public StoredConfig publish(String appId, String cluster, String namespace, String content,
            ConfigFormat requestedFormat) {
        String a = requireToken(appId, "appId");
        String c = requireToken(cluster, "cluster");
        String n = canonicalNamespace(namespace);
        String text = content == null ? "" : content;
        if (text.length() > MAX_CONTENT_LENGTH) {
            throw new IllegalArgumentException("配置内容超过 2MB 上限");
        }
        ConfigFormat format = requestedFormat == null ? ConfigFormat.fromNamespace(n) : requestedFormat;
        List<LongPollWaiter> completedWaiters = new ArrayList<>();
        List<List<ApolloNotification>> completedNotifications = new ArrayList<>();
        StoredConfig stored;
        synchronized (monitor) {
            long previousSequence = sequence;
            String configKey = key(a, c, n);
            StoredConfig previous = configs.get(configKey);
            Long previousNotificationId = notificationIds.get(configKey);
            long id = ++sequence;
            long now = System.currentTimeMillis();
            String releaseKey = now + "-" + sha256Hex(text).substring(0, 16) + "-" + id;
            stored = new StoredConfig(a, c, n, format, text, releaseKey, id, now);
            configs.put(configKey, stored);
            notificationIds.put(configKey, id);
            try {
                persistLocked();
            } catch (RuntimeException e) {
                sequence = previousSequence;
                if (previousNotificationId == null) {
                    notificationIds.remove(configKey);
                } else {
                    notificationIds.put(configKey, previousNotificationId);
                }
                if (previous == null) {
                    configs.remove(configKey);
                } else {
                    configs.put(configKey, previous);
                }
                throw e;
            }
            collectWaitersLocked(a, c, n, completedWaiters, completedNotifications);
        }
        dispatch(completedWaiters, completedNotifications);
        return stored;
    }

    private void loadFromDisk() {
        if (storageFile == null) {
            return;
        }
        try {
            Files.createDirectories(dataDir);
        } catch (IOException e) {
            throw new IllegalStateException("无法创建 Apollo 持久化目录: " + dataDir.toAbsolutePath(), e);
        }
        if (!Files.exists(storageFile)) {
            return;
        }
        try {
            byte[] bytes = Files.readAllBytes(storageFile);
            if (bytes.length == 0) {
                return;
            }
            JsonNode root = MAPPER.readTree(bytes);
            JsonNode entries = root == null ? null : root.get("configs");
            if (entries == null || !entries.isArray()) {
                LOG.warn("Apollo 持久化文件格式无效，忽略其内容: {}", storageFile.toAbsolutePath());
                return;
            }
            for (JsonNode node : entries) {
                try {
                    String appId = requireToken(text(node, "appId"), "appId");
                    String cluster = requireToken(text(node, "cluster"), "cluster");
                    String namespace = canonicalNamespace(text(node, "namespace"));
                    String content = text(node, "content");
                    if (content == null) {
                        content = "";
                    }
                    if (content.length() > MAX_CONTENT_LENGTH) {
                        throw new IllegalArgumentException("配置内容超过 2MB 上限");
                    }
                    ConfigFormat format = ConfigFormat.fromNamespace(namespace);
                    String storedFormat = textOrNull(node, "format");
                    if (storedFormat != null && !storedFormat.isBlank()) {
                        try {
                            format = ConfigFormat.parse(storedFormat);
                        } catch (IllegalArgumentException ignored) {
                            // Older persistence files only have namespace-derived formats.
                        }
                    }
                    long releaseId = longValue(node, "releaseId");
                    long updatedAt = longValue(node, "updatedAt");
                    long fallbackNow = System.currentTimeMillis();
                    if (updatedAt <= 0) {
                        updatedAt = fallbackNow;
                    }
                    if (releaseId <= 0) {
                        releaseId = ++sequence;
                    } else {
                        sequence = Math.max(sequence, releaseId);
                    }
                    String releaseKey = text(node, "releaseKey");
                    if (releaseKey == null || releaseKey.isBlank()) {
                        releaseKey = updatedAt + "-" + sha256Hex(content).substring(0, 16) + "-" + releaseId;
                    }
                    StoredConfig stored = new StoredConfig(appId, cluster, namespace, format, content,
                            releaseKey, releaseId, updatedAt);
                    configs.put(key(appId, cluster, namespace), stored);
                } catch (RuntimeException e) {
                    LOG.warn("Apollo 持久化文件中有无效配置项，已跳过: {}", e.getMessage());
                }
            }
        } catch (IOException | RuntimeException e) {
            LOG.warn("读取 Apollo 持久化文件失败，当前以空配置启动: {} ({})",
                    storageFile.toAbsolutePath(), e.getMessage());
        }
    }

    private void persistLocked() {
        if (storageFile == null) {
            return;
        }
        Map<String, Object> root = new LinkedHashMap<>();
        root.put("version", 1);
        List<Map<String, Object>> entries = new ArrayList<>();
        for (StoredConfig config : configs.values()) {
            Map<String, Object> entry = new LinkedHashMap<>();
            entry.put("appId", config.appId());
            entry.put("cluster", config.cluster());
            entry.put("namespace", config.namespace());
            entry.put("format", config.format().name().toLowerCase(Locale.ROOT));
            entry.put("content", config.content());
            entry.put("releaseKey", config.releaseKey());
            entry.put("releaseId", config.releaseId());
            entry.put("updatedAt", config.updatedAt());
            entries.add(entry);
        }
        root.put("configs", entries);
        try {
            Files.createDirectories(dataDir);
            byte[] bytes = MAPPER.writeValueAsBytes(root);
            Path temp = Files.createTempFile(dataDir, "configs-", ".tmp");
            try {
                Files.write(temp, bytes);
                try {
                    Files.move(temp, storageFile, StandardCopyOption.REPLACE_EXISTING,
                            StandardCopyOption.ATOMIC_MOVE);
                } catch (AtomicMoveNotSupportedException e) {
                    Files.move(temp, storageFile, StandardCopyOption.REPLACE_EXISTING);
                }
            } finally {
                Files.deleteIfExists(temp);
            }
        } catch (IOException e) {
            throw new IllegalStateException("Apollo 配置持久化失败: " + e.getMessage(), e);
        }
    }

    private static String text(JsonNode node, String field) {
        JsonNode value = node == null ? null : node.get(field);
        return value == null || value.isNull() ? null : value.asString();
    }

    private static long longValue(JsonNode node, String field) {
        JsonNode value = node == null ? null : node.get(field);
        if (value == null || value.isNull()) {
            return 0L;
        }
        if (value.isNumber()) {
            return value.asLong();
        }
        try {
            return Long.parseLong(value.asString().trim());
        } catch (RuntimeException e) {
            return 0L;
        }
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

    private static String textOrNull(JsonNode node, String field) {
        JsonNode value = node == null ? null : node.get(field);
        return value == null || value.isNull() ? null : value.asString();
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
     * Deletes an exact config (no cluster fallback) from memory and the persistence file.
     * Deletion is idempotent and wakes matching long-poll waiters with a newer notification id
     * so clients notice immediately instead of waiting for the long-poll timeout.
     *
     * @return the removed config, or {@code null} when it did not exist
     */
    public StoredConfig deleteExact(String appId, String cluster, String namespace) {
        String a = requireToken(appId, "appId");
        String c = requireToken(cluster, "cluster");
        String n = canonicalNamespace(namespace);
        String configKey = key(a, c, n);
        List<LongPollWaiter> completedWaiters = new ArrayList<>();
        List<List<ApolloNotification>> completedNotifications = new ArrayList<>();
        StoredConfig previous;
        synchronized (monitor) {
            previous = configs.remove(configKey);
            if (previous == null) {
                return null;
            }
            try {
                persistLocked();
            } catch (RuntimeException e) {
                configs.put(configKey, previous);
                throw e;
            }
            long notificationId = ++sequence;
            notificationIds.put(configKey, notificationId);
            collectWaitersLocked(a, c, n, completedWaiters, completedNotifications);
        }
        dispatch(completedWaiters, completedNotifications);
        return previous;
    }

    /**
     * Deletes every config matching the filters (appId required; cluster and namespace are
     * optional). Persists once, bumps one notification id for each removed config and wakes
     * matching long-poll waiters.
     */
    public List<StoredConfig> deleteMatching(String appId, String cluster, String namespace) {
        String a = requireToken(appId, "appId");
        String c = cluster == null || cluster.isBlank() ? null : requireToken(cluster, "cluster");
        String n = namespace == null || namespace.isBlank() ? null : canonicalNamespace(namespace);
        List<LongPollWaiter> completedWaiters = new ArrayList<>();
        List<List<ApolloNotification>> completedNotifications = new ArrayList<>();
        List<StoredConfig> removed = new ArrayList<>();
        synchronized (monitor) {
            List<String> keys = new ArrayList<>();
            for (Map.Entry<String, StoredConfig> entry : configs.entrySet()) {
                StoredConfig config = entry.getValue();
                if (!config.appId().equals(a)) {
                    continue;
                }
                if (c != null && !config.cluster().equals(c)) {
                    continue;
                }
                if (n != null && !config.namespace().equals(n)) {
                    continue;
                }
                keys.add(entry.getKey());
            }
            if (keys.isEmpty()) {
                return List.of();
            }
            Map<String, StoredConfig> removedByKey = new LinkedHashMap<>();
            Map<String, Long> previousNotificationIds = new HashMap<>();
            for (String configKey : keys) {
                removedByKey.put(configKey, configs.remove(configKey));
                previousNotificationIds.put(configKey, notificationIds.get(configKey));
            }
            try {
                persistLocked();
            } catch (RuntimeException e) {
                configs.putAll(removedByKey);
                for (String configKey : keys) {
                    Long previous = previousNotificationIds.get(configKey);
                    if (previous == null) {
                        notificationIds.remove(configKey);
                    } else {
                        notificationIds.put(configKey, previous);
                    }
                }
                throw e;
            }
            long notificationId = ++sequence;
            for (String configKey : keys) {
                StoredConfig removedConfig = removedByKey.get(configKey);
                notificationIds.put(configKey, notificationId);
                removed.add(removedConfig);
                collectWaitersLocked(removedConfig.appId(), removedConfig.cluster(), removedConfig.namespace(),
                        completedWaiters, completedNotifications);
            }
        }
        removed.sort(Comparator.comparing(StoredConfig::appId)
                .thenComparing(StoredConfig::cluster)
                .thenComparing(StoredConfig::namespace));
        dispatch(completedWaiters, completedNotifications);
        return List.copyOf(removed);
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
        String exactKey = key(appId, cluster, canonicalNamespace);
        long latest = notificationIds.getOrDefault(exactKey, -1L);
        StoredConfig exact = configs.get(exactKey);
        if (exact != null) {
            latest = Math.max(latest, exact.releaseId());
        }
        if (!DEFAULT_CLUSTER.equals(cluster)) {
            String fallbackKey = key(appId, DEFAULT_CLUSTER, canonicalNamespace);
            latest = Math.max(latest, notificationIds.getOrDefault(fallbackKey, -1L));
            StoredConfig fallback = configs.get(fallbackKey);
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
