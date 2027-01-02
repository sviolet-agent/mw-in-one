package io.mwone.plugins.zookeeper;

import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * In-memory ZooKeeper data tree, sessions and watch table shared by every ensemble port.
 */
final class ZkStore {

    private static final SecureRandom RANDOM = new SecureRandom();
    private static final int WATCH_ONCE = 0;
    private static final int WATCH_PERSISTENT = 1;
    private static final int WATCH_RECURSIVE = 2;

    private final int minSessionTimeoutMs;
    private final int maxSessionTimeoutMs;

    private final Map<String, ZkNode> nodes = new HashMap<>();
    private final Map<Long, Session> sessions = new LinkedHashMap<>();
    private final Map<String, Set<WatchKey>> dataWatches = new HashMap<>();
    private final Map<String, Set<WatchKey>> childWatches = new HashMap<>();

    private long zxid;
    private long sessionSeq;
    private long ephemeralCount;

    ZkStore(int minSessionTimeoutMs, int maxSessionTimeoutMs) {
        this.minSessionTimeoutMs = Math.max(1, minSessionTimeoutMs);
        this.maxSessionTimeoutMs = Math.max(this.minSessionTimeoutMs, maxSessionTimeoutMs);
        long now = System.currentTimeMillis();
        ZkNode root = new ZkNode("/", new byte[0], 0, 0, now, now, 0, 0);
        nodes.put("/", root);
    }

    // ------------------------------------------------------------------ sessions

    synchronized Session createSession(int requestedTimeoutMs, ZkConnection connection) {
        int timeout = Math.max(minSessionTimeoutMs, Math.min(maxSessionTimeoutMs,
                requestedTimeoutMs > 0 ? requestedTimeoutMs : minSessionTimeoutMs));
        long id;
        do {
            id = ((System.currentTimeMillis() << 16) | (++sessionSeq & 0xFFFF)) & Long.MAX_VALUE;
        } while (id == 0 || sessions.containsKey(id));
        byte[] passwd = new byte[16];
        RANDOM.nextBytes(passwd);
        Session session = new Session(id, timeout, passwd, connection);
        sessions.put(id, session);
        return session;
    }

    synchronized Session reconnect(long sessionId, byte[] passwd, ZkConnection connection) {
        Session session = sessions.get(sessionId);
        if (session == null) {
            return null;
        }
        if (passwd != null && passwd.length == session.passwd.length && !java.util.Arrays.equals(passwd, session.passwd)) {
            return null;
        }
        if (connection != null) {
            session.connection = connection;
        }
        session.lastActivityMs = System.currentTimeMillis();
        return session;
    }

    synchronized void detach(long sessionId, ZkConnection connection) {
        Session session = sessions.get(sessionId);
        if (session != null && session.connection == connection) {
            session.connection = null;
        }
    }

    synchronized void touch(long sessionId) {
        Session session = sessions.get(sessionId);
        if (session != null) {
            session.lastActivityMs = System.currentTimeMillis();
        }
    }

    synchronized boolean isActive(long sessionId) {
        return sessions.containsKey(sessionId);
    }

    /**
     * Expires sessions that have not sent anything for their negotiated timeout. Ephemeral nodes
     * owned by the expired session are deleted and watchers are notified; the client connection is
     * sent a SessionExpired event and closed.
     */
    synchronized void expireSessions() {
        long now = System.currentTimeMillis();
        List<Session> due = new ArrayList<>();
        for (Session session : sessions.values()) {
            if (now - session.lastActivityMs > session.timeoutMs) {
                due.add(session);
            }
        }
        for (Session session : due) {
            ZkConnection connection = session.connection;
            List<WatchEvent> events = removeSessionInternal(session);
            dispatchEvents(events);
            if (connection != null && connection.isOpen()) {
                connection.sendExpiredAndClose();
            }
        }
    }

    synchronized OpResult closeSession(long sessionId) {
        Session session = sessions.get(sessionId);
        if (session == null) {
            return OpResult.ok(null, List.of());
        }
        List<WatchEvent> events = removeSessionInternal(session);
        return OpResult.ok(null, events);
    }

    private List<WatchEvent> removeSessionInternal(Session session) {
        Map<String, WatchEvent> events = new LinkedHashMap<>();
        for (String path : new ArrayList<>(session.ephemerals)) {
            ZkNode node = nodes.get(path);
            if (node != null && node.ephemeralOwner == session.id) {
                deleteNodeInternal(path, -1, events);
            }
        }
        removeWatchesOfSession(session.id);
        sessions.remove(session.id);
        return new ArrayList<>(events.values());
    }

    private void removeWatchesOfSession(long sessionId) {
        dataWatches.entrySet().removeIf(e -> {
            e.getValue().removeIf(w -> w.sessionId == sessionId);
            return e.getValue().isEmpty();
        });
        childWatches.entrySet().removeIf(e -> {
            e.getValue().removeIf(w -> w.sessionId == sessionId);
            return e.getValue().isEmpty();
        });
    }

    // ------------------------------------------------------------------ requests

    synchronized OpResult process(long sessionId, int type, ZkProtocol.JuteReader r) {
        Session session = sessions.get(sessionId);
        if (session == null) {
            return OpResult.error(ZkProtocol.ERR_SESSION_EXPIRED);
        }
        session.lastActivityMs = System.currentTimeMillis();
        Map<String, WatchEvent> events = new LinkedHashMap<>();
        try {
            switch (type) {
                case ZkProtocol.OP_CREATE: {
                    String path = r.readString();
                    byte[] data = r.readBuffer();
                    r.skipAclVector();
                    int flags = r.readInt();
                    return create(session, path, data, flags, false, events);
                }
                case ZkProtocol.OP_CREATE2:
                case ZkProtocol.OP_CREATE_CONTAINER: {
                    String path = r.readString();
                    byte[] data = r.readBuffer();
                    r.skipAclVector();
                    int flags = r.readInt();
                    return create(session, path, data, flags, true, events);
                }
                case ZkProtocol.OP_CREATE_TTL: {
                    r.readString();
                    r.readBuffer();
                    r.skipAclVector();
                    r.readInt();
                    r.readLong();
                    return OpResult.error(ZkProtocol.ERR_UNIMPLEMENTED);
                }
                case ZkProtocol.OP_DELETE:
                case ZkProtocol.OP_DELETE_CONTAINER: {
                    String path = r.readString();
                    int version = r.readInt();
                    return delete(path, version, events);
                }
                case ZkProtocol.OP_EXISTS: {
                    String path = r.readString();
                    boolean watch = r.readBool();
                    ZkNode node = nodes.get(path);
                    if (watch) {
                        addDataWatch(path, session.id, WATCH_ONCE);
                    }
                    if (node == null) {
                        return OpResult.error(ZkProtocol.ERR_NO_NODE);
                    }
                    return OpResult.ok(ZkProtocol.statBody(node.stat()), events);
                }
                case ZkProtocol.OP_GET_DATA: {
                    String path = r.readString();
                    boolean watch = r.readBool();
                    ZkNode node = nodes.get(path);
                    if (node == null) {
                        return OpResult.error(ZkProtocol.ERR_NO_NODE);
                    }
                    if (watch) {
                        addDataWatch(path, session.id, WATCH_ONCE);
                    }
                    return OpResult.ok(getDataBody(node), events);
                }
                case ZkProtocol.OP_SET_DATA: {
                    String path = r.readString();
                    byte[] data = r.readBuffer();
                    int version = r.readInt();
                    ZkNode node = nodes.get(path);
                    if (node == null) {
                        return OpResult.error(ZkProtocol.ERR_NO_NODE);
                    }
                    if (version != -1 && version != node.version) {
                        return OpResult.error(ZkProtocol.ERR_BAD_VERSION);
                    }
                    long z = ++zxid;
                    long now = System.currentTimeMillis();
                    node.data = data == null ? new byte[0] : data;
                    node.version++;
                    node.mzxid = z;
                    node.mtime = now;
                    trigger(dataWatches, path, ZkProtocol.EVENT_NODE_DATA_CHANGED, events);
                    return OpResult.ok(ZkProtocol.statBody(node.stat()), events);
                }
                case ZkProtocol.OP_GET_CHILDREN:
                case ZkProtocol.OP_GET_CHILDREN2: {
                    String path = r.readString();
                    boolean watch = r.readBool();
                    ZkNode node = nodes.get(path);
                    if (node == null) {
                        return OpResult.error(ZkProtocol.ERR_NO_NODE);
                    }
                    if (watch) {
                        addChildWatch(path, session.id, WATCH_ONCE);
                    }
                    List<String> children = new ArrayList<>(node.children.keySet());
                    children.sort(Comparator.naturalOrder());
                    java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
                    ZkProtocol.JuteWriter w = new ZkProtocol.JuteWriter(out);
                    w.writeStringVector(children);
                    if (type == ZkProtocol.OP_GET_CHILDREN2) {
                        w.writeStat(node.stat());
                    }
                    return OpResult.ok(out.toByteArray(), events);
                }
                case ZkProtocol.OP_GET_ACL: {
                    String path = r.readString();
                    ZkNode node = nodes.get(path);
                    if (node == null) {
                        return OpResult.error(ZkProtocol.ERR_NO_NODE);
                    }
                    java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
                    ZkProtocol.JuteWriter w = new ZkProtocol.JuteWriter(out);
                    w.writeOpenAcl();
                    w.writeStat(node.stat());
                    return OpResult.ok(out.toByteArray(), events);
                }
                case ZkProtocol.OP_SET_ACL: {
                    String path = r.readString();
                    r.skipAclVector();
                    int version = r.readInt();
                    ZkNode node = nodes.get(path);
                    if (node == null) {
                        return OpResult.error(ZkProtocol.ERR_NO_NODE);
                    }
                    if (version != -1 && version != node.aversion) {
                        return OpResult.error(ZkProtocol.ERR_BAD_VERSION);
                    }
                    node.aversion++;
                    long z = ++zxid;
                    node.mzxid = z;
                    node.mtime = System.currentTimeMillis();
                    return OpResult.ok(ZkProtocol.statBody(node.stat()), events);
                }
                case ZkProtocol.OP_SYNC: {
                    String path = r.readString();
                    java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
                    ZkProtocol.JuteWriter w = new ZkProtocol.JuteWriter(out);
                    w.writeString(path);
                    return OpResult.ok(out.toByteArray(), events);
                }
                case ZkProtocol.OP_CHECK: {
                    String path = r.readString();
                    int version = r.readInt();
                    ZkNode node = nodes.get(path);
                    if (node == null) {
                        return OpResult.error(ZkProtocol.ERR_NO_NODE);
                    }
                    if (version != -1 && version != node.version) {
                        return OpResult.error(ZkProtocol.ERR_BAD_VERSION);
                    }
                    return OpResult.ok(null, events);
                }
                case ZkProtocol.OP_ADD_WATCH: {
                    String path = r.readString();
                    int mode = r.readInt();
                    if (!validPath(path)) {
                        return OpResult.error(ZkProtocol.ERR_BAD_ARGUMENTS);
                    }
                    if (mode == ZkProtocol.ADD_WATCH_PERSISTENT) {
                        addDataWatch(path, session.id, WATCH_PERSISTENT);
                        addChildWatch(path, session.id, WATCH_PERSISTENT);
                    } else if (mode == ZkProtocol.ADD_WATCH_PERSISTENT_RECURSIVE) {
                        addDataWatch(path, session.id, WATCH_RECURSIVE);
                        addChildWatch(path, session.id, WATCH_RECURSIVE);
                    } else {
                        return OpResult.error(ZkProtocol.ERR_BAD_ARGUMENTS);
                    }
                    // The official client submits addWatch with an ErrorResponse record as its
                    // success body, so a successful reply must carry ErrorResponse(0).
                    return OpResult.ok(ZkProtocol.errorBody(0), events);
                }
                case ZkProtocol.OP_REMOVE_WATCHES: {
                    String path = r.readString();
                    int watcherType = r.readInt();
                    return removeWatches(session.id, path, watcherType, events);
                }
                case ZkProtocol.OP_CHECK_WATCHES: {
                    String path = r.readString();
                    int watcherType = r.readInt();
                    boolean present = hasWatcher(dataWatches, path, session.id, watcherType == ZkProtocol.WATCHER_TYPE_DATA
                            || watcherType == ZkProtocol.WATCHER_TYPE_ANY)
                            || hasWatcher(childWatches, path, session.id, watcherType == ZkProtocol.WATCHER_TYPE_CHILDREN
                            || watcherType == ZkProtocol.WATCHER_TYPE_ANY);
                    if (!present) {
                        return OpResult.error(ZkProtocol.ERR_NO_WATCHER);
                    }
                    return OpResult.ok(null, events);
                }
                case ZkProtocol.OP_SET_WATCHES: {
                    r.readLong();
                    List<String> data = r.readStringVector();
                    List<String> exist = r.readStringVector();
                    List<String> child = r.readStringVector();
                    registerSetWatches(session.id, data, exist, child, List.of(), List.of());
                    return OpResult.ok(null, events);
                }
                case ZkProtocol.OP_SET_WATCHES2: {
                    r.readLong();
                    List<String> data = r.readStringVector();
                    List<String> exist = r.readStringVector();
                    List<String> child = r.readStringVector();
                    List<String> persistent = r.readStringVector();
                    List<String> recursive = r.readStringVector();
                    registerSetWatches(session.id, data, exist, child, persistent, recursive);
                    return OpResult.ok(null, events);
                }
                case ZkProtocol.OP_GET_EPHEMERALS: {
                    String prefix = r.readString();
                    List<String> result = new ArrayList<>();
                    for (String p : session.ephemerals) {
                        if (prefix == null || prefix.isEmpty() || p.startsWith(prefix)) {
                            result.add(p);
                        }
                    }
                    result.sort(Comparator.naturalOrder());
                    java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
                    ZkProtocol.JuteWriter w = new ZkProtocol.JuteWriter(out);
                    w.writeStringVector(result);
                    return OpResult.ok(out.toByteArray(), events);
                }
                case ZkProtocol.OP_GET_ALL_CHILDREN_NUMBER: {
                    String path = r.readString();
                    ZkNode node = nodes.get(path);
                    if (node == null) {
                        return OpResult.error(ZkProtocol.ERR_NO_NODE);
                    }
                    int count = countDescendants(node);
                    java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
                    ZkProtocol.JuteWriter w = new ZkProtocol.JuteWriter(out);
                    w.writeInt(count);
                    return OpResult.ok(out.toByteArray(), events);
                }
                case ZkProtocol.OP_AUTH: {
                    r.readInt();
                    r.readString();
                    r.readBuffer();
                    return OpResult.ok(null, events);
                }
                case ZkProtocol.OP_CLOSE_SESSION: {
                    List<WatchEvent> closed = removeSessionInternal(session);
                    return OpResult.ok(null, closed);
                }
                case ZkProtocol.OP_MULTI:
                case ZkProtocol.OP_MULTI_READ:
                case ZkProtocol.OP_RECONFIG:
                case ZkProtocol.OP_WHO_AM_I:
                    return OpResult.error(ZkProtocol.ERR_UNIMPLEMENTED);
                default:
                    return OpResult.error(ZkProtocol.ERR_UNIMPLEMENTED);
            }
        } catch (RuntimeException e) {
            return OpResult.error(-5);
        }
    }

    private void registerSetWatches(long sessionId, List<String> data, List<String> exist, List<String> child,
                                    List<String> persistent, List<String> recursive) {
        for (String p : safe(data)) {
            if (validPath(p)) {
                addDataWatch(p, sessionId, WATCH_ONCE);
            }
        }
        for (String p : safe(exist)) {
            if (validPath(p)) {
                addDataWatch(p, sessionId, WATCH_ONCE);
            }
        }
        for (String p : safe(child)) {
            if (validPath(p)) {
                addChildWatch(p, sessionId, WATCH_ONCE);
            }
        }
        for (String p : safe(persistent)) {
            if (validPath(p)) {
                addDataWatch(p, sessionId, WATCH_PERSISTENT);
                addChildWatch(p, sessionId, WATCH_PERSISTENT);
            }
        }
        for (String p : safe(recursive)) {
            if (validPath(p)) {
                addDataWatch(p, sessionId, WATCH_RECURSIVE);
                addChildWatch(p, sessionId, WATCH_RECURSIVE);
            }
        }
    }

    private static List<String> safe(List<String> list) {
        return list == null ? List.of() : list;
    }

    private OpResult create(Session session, String path, byte[] data, int flags, boolean withStat,
                            Map<String, WatchEvent> events) {
        if (!validPath(path)) {
            return OpResult.error(ZkProtocol.ERR_BAD_ARGUMENTS);
        }
        if ("/".equals(path)) {
            return OpResult.error(ZkProtocol.ERR_NODE_EXISTS);
        }
        String parentPath = parent(path);
        String name = name(path);
        ZkNode parent = nodes.get(parentPath);
        if (parent == null) {
            return OpResult.error(ZkProtocol.ERR_NO_NODE);
        }
        if (parent.ephemeralOwner != 0) {
            return OpResult.error(ZkProtocol.ERR_NO_CHILDREN_FOR_EPHEMERALS);
        }
        boolean container;
        boolean ephemeral;
        boolean sequential;
        if (flags == 4) {
            container = true;
            ephemeral = false;
            sequential = false;
        } else if (flags >= 0 && flags <= 3) {
            container = false;
            ephemeral = (flags & 1) != 0;
            sequential = (flags & 2) != 0;
        } else {
            return OpResult.error(ZkProtocol.ERR_BAD_ARGUMENTS);
        }
        String actualPath = path;
        if (sequential) {
            actualPath = path + String.format("%010d", parent.nextSeq++);
        }
        if (nodes.containsKey(actualPath)) {
            return OpResult.error(ZkProtocol.ERR_NODE_EXISTS);
        }
        long z = ++zxid;
        long now = System.currentTimeMillis();
        byte[] d = data == null ? new byte[0] : data;
        ZkNode node = new ZkNode(actualPath, d, z, z, now, now, ephemeral ? session.id : 0, z);
        node.container = container;
        nodes.put(actualPath, node);
        parent.children.put(name(actualPath), node);
        parent.cversion++;
        parent.pzxid = z;
        if (ephemeral) {
            session.ephemerals.add(actualPath);
            ephemeralCount++;
        }
        trigger(dataWatches, actualPath, ZkProtocol.EVENT_NODE_CREATED, events);
        trigger(childWatches, parentPath, ZkProtocol.EVENT_NODE_CHILDREN_CHANGED, events);
        java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
        ZkProtocol.JuteWriter w = new ZkProtocol.JuteWriter(out);
        w.writeString(actualPath);
        if (withStat) {
            w.writeStat(node.stat());
        }
        return OpResult.ok(out.toByteArray(), events);
    }

    private OpResult delete(String path, int version, Map<String, WatchEvent> events) {
        if (!validPath(path) || "/".equals(path)) {
            return OpResult.error(ZkProtocol.ERR_BAD_ARGUMENTS);
        }
        ZkNode node = nodes.get(path);
        if (node == null) {
            return OpResult.error(ZkProtocol.ERR_NO_NODE);
        }
        if (!node.children.isEmpty()) {
            return OpResult.error(ZkProtocol.ERR_NOT_EMPTY);
        }
        if (version != -1 && version != node.version) {
            return OpResult.error(ZkProtocol.ERR_BAD_VERSION);
        }
        deleteNodeInternal(path, version, events);
        return OpResult.ok(null, events);
    }

    private void deleteNodeInternal(String path, int version, Map<String, WatchEvent> events) {
        ZkNode node = nodes.get(path);
        if (node == null || "/".equals(path) || !node.children.isEmpty()) {
            return;
        }
        String parentPath = parent(path);
        ZkNode parent = nodes.get(parentPath);
        long z = ++zxid;
        nodes.remove(path);
        if (parent != null) {
            parent.children.remove(name(path));
            parent.cversion++;
            parent.pzxid = z;
        }
        if (node.ephemeralOwner != 0) {
            Session owner = sessions.get(node.ephemeralOwner);
            if (owner != null && owner.ephemerals.remove(path)) {
                ephemeralCount--;
            }
        }
        trigger(dataWatches, path, ZkProtocol.EVENT_NODE_DELETED, events);
        trigger(childWatches, path, ZkProtocol.EVENT_NODE_DELETED, events);
        if (parentPath != null) {
            trigger(childWatches, parentPath, ZkProtocol.EVENT_NODE_CHILDREN_CHANGED, events);
        }
    }

    private byte[] getDataBody(ZkNode node) {
        java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
        ZkProtocol.JuteWriter w = new ZkProtocol.JuteWriter(out);
        w.writeBuffer(node.data);
        w.writeStat(node.stat());
        return out.toByteArray();
    }

    // ------------------------------------------------------------------ watches

    private void addDataWatch(String path, long sessionId, int mode) {
        addWatch(dataWatches, path, sessionId, mode);
    }

    private void addChildWatch(String path, long sessionId, int mode) {
        addWatch(childWatches, path, sessionId, mode);
    }

    private static void addWatch(Map<String, Set<WatchKey>> map, String path, long sessionId, int mode) {
        map.computeIfAbsent(path, k -> new LinkedHashSet<>()).add(new WatchKey(sessionId, mode));
    }

    private static boolean hasWatcher(Map<String, Set<WatchKey>> map, String path, long sessionId, boolean typeMatches) {
        if (!typeMatches) {
            return false;
        }
        Set<WatchKey> set = map.get(path);
        if (set == null) {
            return false;
        }
        for (WatchKey key : set) {
            if (key.sessionId == sessionId) {
                return true;
            }
        }
        return false;
    }

    private OpResult removeWatches(long sessionId, String path, int watcherType, Map<String, WatchEvent> events) {
        boolean removed = false;
        boolean persistentRemoved = false;
        boolean dataRemoved = false;
        boolean childRemoved = false;
        if (watcherType == ZkProtocol.WATCHER_TYPE_DATA || watcherType == ZkProtocol.WATCHER_TYPE_ANY) {
            Set<WatchKey> set = dataWatches.get(path);
            if (set != null) {
                for (WatchKey key : new ArrayList<>(set)) {
                    if (key.sessionId == sessionId) {
                        set.remove(key);
                        removed = true;
                        if (key.mode == WATCH_ONCE) {
                            dataRemoved = true;
                        } else {
                            persistentRemoved = true;
                        }
                    }
                }
                if (set.isEmpty()) {
                    dataWatches.remove(path);
                }
            }
        }
        if (watcherType == ZkProtocol.WATCHER_TYPE_CHILDREN || watcherType == ZkProtocol.WATCHER_TYPE_ANY) {
            Set<WatchKey> set = childWatches.get(path);
            if (set != null) {
                for (WatchKey key : new ArrayList<>(set)) {
                    if (key.sessionId == sessionId) {
                        set.remove(key);
                        removed = true;
                        if (key.mode == WATCH_ONCE) {
                            childRemoved = true;
                        } else {
                            persistentRemoved = true;
                        }
                    }
                }
                if (set.isEmpty()) {
                    childWatches.remove(path);
                }
            }
        }
        if (!removed) {
            return OpResult.error(ZkProtocol.ERR_NO_WATCHER);
        }
        if (persistentRemoved) {
            addDelivery(events, sessionId, ZkProtocol.EVENT_PERSISTENT_WATCH_REMOVED, path);
        } else if (dataRemoved) {
            addDelivery(events, sessionId, ZkProtocol.EVENT_DATA_WATCH_REMOVED, path);
        } else if (childRemoved) {
            addDelivery(events, sessionId, ZkProtocol.EVENT_CHILD_WATCH_REMOVED, path);
        }
        return OpResult.ok(null, events);
    }

    private void trigger(Map<String, Set<WatchKey>> map, String path, int eventType,
                         Map<String, WatchEvent> events) {
        // exact-path watchers (one-shot and persistent; recursive watchers also receive children
        // events when registered on the exact path, matching ZooKeeper's WatchManager).
        Set<WatchKey> exact = map.get(path);
        if (exact != null) {
            for (WatchKey key : new ArrayList<>(exact)) {
                if (eventType == ZkProtocol.EVENT_NODE_CHILDREN_CHANGED && key.mode == WATCH_RECURSIVE) {
                    continue;
                }
                addDelivery(events, key.sessionId, eventType, path);
                if (key.mode == WATCH_ONCE) {
                    exact.remove(key);
                }
            }
            if (exact.isEmpty()) {
                map.remove(path);
            }
        }
        // persistent recursive watchers on ancestors (children-changed events are not delivered
        // to recursive watchers; they observe NodeCreated/NodeDeleted instead).
        if (eventType != ZkProtocol.EVENT_NODE_CHILDREN_CHANGED) {
            String p = parent(path);
            while (p != null) {
                Set<WatchKey> set = map.get(p);
                if (set != null) {
                    for (WatchKey key : set) {
                        if (key.mode == WATCH_RECURSIVE) {
                            addDelivery(events, key.sessionId, eventType, path);
                        }
                    }
                }
                p = parent(p);
            }
        }
    }

    private static void addDelivery(Map<String, WatchEvent> events, long sessionId, int type, String path) {
        String key = sessionId + ":" + type + ":" + path;
        events.putIfAbsent(key, new WatchEvent(sessionId, type, ZkProtocol.STATE_SYNC_CONNECTED, path));
    }

    void dispatchEvents(List<WatchEvent> events) {
        if (events == null || events.isEmpty()) {
            return;
        }
        List<WatchEvent> copy = new ArrayList<>(events);
        for (WatchEvent event : copy) {
            Session session;
            synchronized (this) {
                session = sessions.get(event.sessionId);
            }
            ZkConnection connection = session == null ? null : session.connection;
            if (connection != null && connection.isOpen()) {
                connection.sendWatchEvent(event.type, event.state, event.path);
            }
        }
    }

    // ------------------------------------------------------------------ stats

    synchronized long currentZxid() {
        return zxid;
    }

    synchronized int nodeCount() {
        return nodes.size();
    }

    synchronized int sessionCount() {
        return sessions.size();
    }

    synchronized long ephemeralCount() {
        return ephemeralCount;
    }

    synchronized int watchCount() {
        int count = 0;
        for (Set<WatchKey> set : dataWatches.values()) {
            count += set.size();
        }
        for (Set<WatchKey> set : childWatches.values()) {
            count += set.size();
        }
        return count;
    }

    // ------------------------------------------------------------------ management snapshots/flush

    record TreeNode(String path, byte[] data, int size, int version, int cversion, int aversion,
                    long ephemeralOwner, boolean container, long czxid, long mzxid, long pzxid,
                    long ctime, long mtime, List<TreeNode> children) {
    }

    record DeleteResult(int deleted, List<String> paths) {
    }

    synchronized TreeNode tree(String path) {
        ZkNode node = nodes.get(path);
        if (node == null) {
            return null;
        }
        return treeNode(node);
    }

    private TreeNode treeNode(ZkNode node) {
        List<String> names = new ArrayList<>(node.children.keySet());
        names.sort(Comparator.naturalOrder());
        List<TreeNode> children = new ArrayList<>(names.size());
        for (String name : names) {
            children.add(treeNode(node.children.get(name)));
        }
        byte[] data = node.data == null ? new byte[0] : node.data.clone();
        return new TreeNode(node.path, data, data.length, node.version, node.cversion, node.aversion,
                node.ephemeralOwner, node.container, node.czxid, node.mzxid, node.pzxid,
                node.ctime, node.mtime, List.copyOf(children));
    }

    /**
     * Deletes a node and all descendants (post-order), or all non-root nodes when path is "/".
     * Watchers are notified and ephemerals are removed from their owning sessions. Idempotent:
     * returns deleted=0 when the path does not exist. The root node is never deleted.
     */
    DeleteResult deleteTree(String path) {
        List<WatchEvent> events = new ArrayList<>();
        DeleteResult result;
        synchronized (this) {
            Map<String, WatchEvent> eventMap = new LinkedHashMap<>();
            List<String> deleted = new ArrayList<>();
            ZkNode node = nodes.get(path);
            if (node == null) {
                result = new DeleteResult(0, List.of());
            } else if ("/".equals(path)) {
                for (ZkNode child : new ArrayList<>(node.children.values())) {
                    deleteSubtreeInternal(child.path, eventMap, deleted);
                }
                result = new DeleteResult(deleted.size(), List.copyOf(deleted));
            } else {
                deleteSubtreeInternal(path, eventMap, deleted);
                result = new DeleteResult(deleted.size(), List.copyOf(deleted));
            }
            events.addAll(eventMap.values());
        }
        dispatchEvents(events);
        return result;
    }

    private void deleteSubtreeInternal(String path, Map<String, WatchEvent> events, List<String> deleted) {
        ZkNode node = nodes.get(path);
        if (node == null) {
            return;
        }
        for (ZkNode child : new ArrayList<>(node.children.values())) {
            deleteSubtreeInternal(child.path, events, deleted);
        }
        if (nodes.get(path) == null) {
            return;
        }
        deleteNodeInternal(path, -1, events);
        deleted.add(path);
    }

    private static int countDescendants(ZkNode node) {
        int count = 0;
        for (ZkNode child : node.children.values()) {
            count += 1 + countDescendants(child);
        }
        return count;
    }

    // ------------------------------------------------------------------ paths

    static boolean validPath(String path) {
        if (path == null || path.isEmpty() || path.charAt(0) != '/') {
            return false;
        }
        if (path.length() > 1 && path.endsWith("/")) {
            return false;
        }
        if (path.indexOf('\0') >= 0 || path.contains("//")) {
            return false;
        }
        return true;
    }

    static String parent(String path) {
        if (path == null || "/".equals(path)) {
            return null;
        }
        int i = path.lastIndexOf('/');
        return i <= 0 ? "/" : path.substring(0, i);
    }

    static String name(String path) {
        int i = path.lastIndexOf('/');
        return path.substring(i + 1);
    }

    static String child(String parent, String name) {
        return "/".equals(parent) ? "/" + name : parent + "/" + name;
    }

    // ------------------------------------------------------------------ records/classes

    record WatchEvent(long sessionId, int type, int state, String path) {
    }

    record OpResult(int err, byte[] body, List<WatchEvent> events) {
        static OpResult ok(byte[] body, List<WatchEvent> events) {
            return new OpResult(ZkProtocol.ERR_OK, body, List.copyOf(events));
        }

        static OpResult ok(byte[] body, Map<String, WatchEvent> events) {
            return new OpResult(ZkProtocol.ERR_OK, body, List.copyOf(events.values()));
        }

        static OpResult error(int err) {
            return new OpResult(err, null, List.of());
        }
    }

    private record WatchKey(long sessionId, int mode) {
    }

    static final class Session {
        final long id;
        final int timeoutMs;
        final byte[] passwd;
        final LinkedHashSet<String> ephemerals = new LinkedHashSet<>();
        ZkConnection connection;
        long lastActivityMs;

        Session(long id, int timeoutMs, byte[] passwd, ZkConnection connection) {
            this.id = id;
            this.timeoutMs = timeoutMs;
            this.passwd = passwd;
            this.connection = connection;
            this.lastActivityMs = System.currentTimeMillis();
        }
    }

    static final class ZkNode {
        final String path;
        byte[] data;
        long czxid;
        long mzxid;
        long ctime;
        long mtime;
        int version;
        int cversion;
        int aversion;
        long ephemeralOwner;
        long pzxid;
        final Map<String, ZkNode> children = new LinkedHashMap<>();
        long nextSeq;
        boolean container;

        ZkNode(String path, byte[] data, long czxid, long mzxid, long ctime, long mtime,
               long ephemeralOwner, long pzxid) {
            this.path = path;
            this.data = data;
            this.czxid = czxid;
            this.mzxid = mzxid;
            this.ctime = ctime;
            this.mtime = mtime;
            this.ephemeralOwner = ephemeralOwner;
            this.pzxid = pzxid;
        }

        Stat stat() {
            return new Stat(czxid, mzxid, ctime, mtime, version, cversion, aversion, ephemeralOwner,
                    data == null ? 0 : data.length, children.size(), pzxid);
        }
    }

    record Stat(long czxid, long mzxid, long ctime, long mtime, int version, int cversion,
                int aversion, long ephemeralOwner, int dataLength, int numChildren, long pzxid) {
    }
}
