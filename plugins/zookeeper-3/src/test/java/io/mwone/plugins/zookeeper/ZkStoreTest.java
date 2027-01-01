package io.mwone.plugins.zookeeper;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.io.ByteArrayOutputStream;
import org.junit.jupiter.api.Test;

/**
 * Session-expiry behavior that is hard to assert through the official client without waiting for
 * production timeouts: an expired session loses its ephemeral nodes and cannot reconnect.
 */
class ZkStoreTest {

    @Test
    void expiredSessionRemovesEphemeralNodesAndCannotReconnect() {
        ZkStore store = new ZkStore(200, 2000);
        ZkStore.Session session = store.createSession(400, null);
        assertEquals(400, session.timeoutMs);

        byte[] create = createRequest("/ephemeral", "data", 1);
        ZkStore.OpResult created = store.process(session.id, ZkProtocol.OP_CREATE,
                new ZkProtocol.JuteReader(create, 0));
        assertEquals(ZkProtocol.ERR_OK, created.err());
        assertEquals(ZkProtocol.ERR_OK, store.process(session.id, ZkProtocol.OP_EXISTS,
                new ZkProtocol.JuteReader(existsRequest("/ephemeral"), 0)).err());

        ZkStore.Session observer = store.createSession(1000, null);
        // Observer gets a one-shot exists watch on an existing node; deletion should trigger it.
        ZkStore.OpResult watched = store.process(observer.id, ZkProtocol.OP_EXISTS,
                new ZkProtocol.JuteReader(existsRequest("/ephemeral", true), 0));
        assertEquals(ZkProtocol.ERR_OK, watched.err());

        session.lastActivityMs = System.currentTimeMillis() - 5000;
        store.expireSessions();

        assertEquals(ZkProtocol.ERR_NO_NODE, store.process(observer.id, ZkProtocol.OP_EXISTS,
                new ZkProtocol.JuteReader(existsRequest("/ephemeral"), 0)).err());
        assertNull(store.reconnect(session.id, session.passwd, null));
        assertEquals(0, store.ephemeralCount());
    }

    @Test
    void reconnectWithPasswordKeepsSessionAndEphemeralNodes() {
        ZkStore store = new ZkStore(200, 2000);
        ZkStore.Session session = store.createSession(1000, null);
        byte[] create = createRequest("/ephemeral", "data", 1);
        assertEquals(ZkProtocol.ERR_OK, store.process(session.id, ZkProtocol.OP_CREATE,
                new ZkProtocol.JuteReader(create, 0)).err());

        ZkStore.Session reconnected = store.reconnect(session.id, session.passwd, null);
        assertEquals(session.id, reconnected.id);
        assertEquals(ZkProtocol.ERR_OK, store.process(session.id, ZkProtocol.OP_EXISTS,
                new ZkProtocol.JuteReader(existsRequest("/ephemeral"), 0)).err());
        assertNull(store.reconnect(session.id, new byte[16], null));
    }

    private static byte[] createRequest(String path, String data, int flags) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ZkProtocol.JuteWriter w = new ZkProtocol.JuteWriter(out);
        w.writeString(path);
        w.writeBuffer(data.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        w.writeInt(0); // empty ACL vector (server ignores ACLs)
        w.writeInt(flags);
        return out.toByteArray();
    }

    private static byte[] existsRequest(String path) {
        return existsRequest(path, false);
    }

    private static byte[] existsRequest(String path, boolean watch) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ZkProtocol.JuteWriter w = new ZkProtocol.JuteWriter(out);
        w.writeString(path);
        w.writeBool(watch);
        return out.toByteArray();
    }
}