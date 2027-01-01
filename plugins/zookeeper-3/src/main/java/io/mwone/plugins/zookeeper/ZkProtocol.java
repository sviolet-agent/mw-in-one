package io.mwone.plugins.zookeeper;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * Minimal Jute wire codec for the ZooKeeper client protocol (3.8.x).
 */
final class ZkProtocol {

    static final int OP_NOTIFICATION = 0;
    static final int OP_CREATE = 1;
    static final int OP_DELETE = 2;
    static final int OP_EXISTS = 3;
    static final int OP_GET_DATA = 4;
    static final int OP_SET_DATA = 5;
    static final int OP_GET_ACL = 6;
    static final int OP_SET_ACL = 7;
    static final int OP_GET_CHILDREN = 8;
    static final int OP_SYNC = 9;
    static final int OP_PING = 11;
    static final int OP_GET_CHILDREN2 = 12;
    static final int OP_CHECK = 13;
    static final int OP_MULTI = 14;
    static final int OP_CREATE2 = 15;
    static final int OP_RECONFIG = 16;
    static final int OP_CHECK_WATCHES = 17;
    static final int OP_REMOVE_WATCHES = 18;
    static final int OP_CREATE_CONTAINER = 19;
    static final int OP_DELETE_CONTAINER = 20;
    static final int OP_CREATE_TTL = 21;
    static final int OP_MULTI_READ = 22;
    static final int OP_AUTH = 100;
    static final int OP_SET_WATCHES = 101;
    static final int OP_GET_EPHEMERALS = 103;
    static final int OP_GET_ALL_CHILDREN_NUMBER = 104;
    static final int OP_SET_WATCHES2 = 105;
    static final int OP_ADD_WATCH = 106;
    static final int OP_WHO_AM_I = 107;
    static final int OP_CLOSE_SESSION = -11;

    static final int ERR_OK = 0;
    static final int ERR_UNIMPLEMENTED = -6;
    static final int ERR_BAD_ARGUMENTS = -8;
    static final int ERR_API = -100;
    static final int ERR_NO_NODE = -101;
    static final int ERR_BAD_VERSION = -103;
    static final int ERR_NO_CHILDREN_FOR_EPHEMERALS = -108;
    static final int ERR_NODE_EXISTS = -110;
    static final int ERR_NOT_EMPTY = -111;
    static final int ERR_SESSION_EXPIRED = -112;
    static final int ERR_NO_WATCHER = -121;

    static final int EVENT_NONE = -1;
    static final int EVENT_NODE_CREATED = 1;
    static final int EVENT_NODE_DELETED = 2;
    static final int EVENT_NODE_DATA_CHANGED = 3;
    static final int EVENT_NODE_CHILDREN_CHANGED = 4;
    static final int EVENT_DATA_WATCH_REMOVED = 5;
    static final int EVENT_CHILD_WATCH_REMOVED = 6;
    static final int EVENT_PERSISTENT_WATCH_REMOVED = 7;

    static final int STATE_SYNC_CONNECTED = 3;
    static final int STATE_EXPIRED = -112;

    static final int WATCHER_TYPE_CHILDREN = 1;
    static final int WATCHER_TYPE_DATA = 2;
    static final int WATCHER_TYPE_ANY = 3;

    static final int ADD_WATCH_PERSISTENT = 0;
    static final int ADD_WATCH_PERSISTENT_RECURSIVE = 1;

    private ZkProtocol() {
    }

    static byte[] frame(byte[] payload) {
        byte[] out = new byte[payload.length + 4];
        writeInt(out, 0, payload.length);
        System.arraycopy(payload, 0, out, 4, payload.length);
        return out;
    }

    static byte[] reply(int xid, long zxid, int err, byte[] body) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        JuteWriter w = new JuteWriter(out);
        w.writeInt(xid);
        w.writeLong(zxid);
        w.writeInt(err);
        if (body != null) {
            w.writeBytes(body);
        }
        return frame(out.toByteArray());
    }

    static byte[] watcherFrame(int eventType, int state, String path) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        JuteWriter w = new JuteWriter(out);
        w.writeInt(-1);
        w.writeLong(-1);
        w.writeInt(0);
        w.writeInt(eventType);
        w.writeInt(state);
        w.writeString(path);
        return frame(out.toByteArray());
    }

    static byte[] connectResponse(int timeoutMs, long sessionId, byte[] passwd, boolean valid) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        JuteWriter w = new JuteWriter(out);
        w.writeInt(0);
        w.writeInt(valid ? timeoutMs : 0);
        w.writeLong(valid ? sessionId : 0);
        w.writeBuffer(valid ? passwd : new byte[16]);
        w.writeBool(false);
        return frame(out.toByteArray());
    }

    static byte[] statBody(ZkStore.Stat stat) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        JuteWriter w = new JuteWriter(out);
        w.writeStat(stat);
        return out.toByteArray();
    }

    /** Error replies carry an ErrorResponse record (a single int) after the ReplyHeader. */
    static byte[] errorBody(int err) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        JuteWriter w = new JuteWriter(out);
        w.writeInt(err);
        return out.toByteArray();
    }

    static final class JuteReader {
        private final byte[] data;
        private int pos;

        JuteReader(byte[] data, int offset) {
            this.data = data;
            this.pos = offset;
        }

        int remaining() {
            return data.length - pos;
        }

        int readInt() {
            require(4);
            int v = readIntAt(data, pos);
            pos += 4;
            return v;
        }

        long readLong() {
            require(8);
            long v = ((long) readIntAt(data, pos) << 32) | (readIntAt(data, pos + 4) & 0xffffffffL);
            pos += 8;
            return v;
        }

        boolean readBool() {
            require(1);
            return data[pos++] != 0;
        }

        String readString() {
            int len = readInt();
            if (len < 0) {
                return null;
            }
            require(len);
            String s = new String(data, pos, len, StandardCharsets.UTF_8);
            pos += len;
            return s;
        }

        byte[] readBuffer() {
            int len = readInt();
            if (len < 0) {
                return null;
            }
            require(len);
            byte[] b = new byte[len];
            System.arraycopy(data, pos, b, 0, len);
            pos += len;
            return b;
        }

        List<String> readStringVector() {
            int count = readInt();
            if (count < 0) {
                return List.of();
            }
            if (count > 1_000_000) {
                throw new IllegalArgumentException("vector too large");
            }
            List<String> list = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                list.add(readString());
            }
            return list;
        }

        void skipInt() {
            readInt();
        }

        void skipString() {
            readString();
        }

        void skipAclVector() {
            int count = readInt();
            if (count < 0) {
                return;
            }
            for (int i = 0; i < count; i++) {
                skipInt();
                skipString();
                skipString();
            }
        }

        private void require(int n) {
            if (n < 0 || pos + n > data.length) {
                throw new IllegalArgumentException("truncated jute record");
            }
        }

        private static int readIntAt(byte[] b, int offset) {
            return ((b[offset] & 0xff) << 24) | ((b[offset + 1] & 0xff) << 16)
                    | ((b[offset + 2] & 0xff) << 8) | (b[offset + 3] & 0xff);
        }
    }

    static final class JuteWriter {
        private final ByteArrayOutputStream out;

        JuteWriter(ByteArrayOutputStream out) {
            this.out = out;
        }

        void writeInt(int v) {
            out.write((v >>> 24) & 0xff);
            out.write((v >>> 16) & 0xff);
            out.write((v >>> 8) & 0xff);
            out.write(v & 0xff);
        }

        void writeLong(long v) {
            writeInt((int) (v >>> 32));
            writeInt((int) v);
        }

        void writeBool(boolean v) {
            out.write(v ? 1 : 0);
        }

        void writeString(String s) {
            if (s == null) {
                writeInt(-1);
                return;
            }
            byte[] b = s.getBytes(StandardCharsets.UTF_8);
            writeInt(b.length);
            writeRaw(b);
        }

        void writeBuffer(byte[] b) {
            if (b == null) {
                writeInt(-1);
                return;
            }
            writeInt(b.length);
            writeRaw(b);
        }

        void writeStringVector(List<String> values) {
            if (values == null) {
                writeInt(-1);
                return;
            }
            writeInt(values.size());
            for (String v : values) {
                writeString(v);
            }
        }

        void writeBytes(byte[] b) {
            writeRaw(b);
        }

        void writeStat(ZkStore.Stat s) {
            writeLong(s.czxid());
            writeLong(s.mzxid());
            writeLong(s.ctime());
            writeLong(s.mtime());
            writeInt(s.version());
            writeInt(s.cversion());
            writeInt(s.aversion());
            writeLong(s.ephemeralOwner());
            writeInt(s.dataLength());
            writeInt(s.numChildren());
            writeLong(s.pzxid());
        }

        void writeOpenAcl() {
            writeInt(1);
            writeInt(31);
            writeString("world");
            writeString("anyone");
        }

        private void writeRaw(byte[] b) {
            out.write(b, 0, b.length);
        }
    }

    private static void writeInt(byte[] b, int offset, int v) {
        b[offset] = (byte) (v >>> 24);
        b[offset + 1] = (byte) (v >>> 16);
        b[offset + 2] = (byte) (v >>> 8);
        b[offset + 3] = (byte) v;
    }
}
