package io.mwone.plugins.zookeeper;

import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Per-connection ZooKeeper protocol handler: connect handshake, request dispatch, watcher delivery
 * and session lifecycle notifications.
 */
final class ZkChannelHandler extends SimpleChannelInboundHandler<ZkFrameDecoder.Frame> {

    private static final Logger log = LoggerFactory.getLogger(ZkChannelHandler.class);

    private final ZookeeperServer server;
    private ZkConnection connection;
    private long sessionId;
    private boolean connected;

    ZkChannelHandler(ZookeeperServer server) {
        this.server = server;
    }

    @Override
    public void channelActive(ChannelHandlerContext ctx) {
        connection = new ZkConnection(ctx.channel());
        server.connectionOpened(connection);
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        if (connected && sessionId != 0) {
            server.store().detach(sessionId, connection);
        }
        if (connection != null) {
            server.connectionClosed(connection);
        }
        connected = false;
        sessionId = 0;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, ZkFrameDecoder.Frame frame) {
        if (frame.fourLetter() != null) {
            server.handleFourLetter(frame.fourLetter(), connection);
            return;
        }
        byte[] payload = frame.payload();
        if (payload == null) {
            ctx.close();
            return;
        }
        if (!connected) {
            handleConnect(payload);
        } else {
            handleRequest(payload);
        }
    }

    private void handleConnect(byte[] payload) {
        try {
            ZkProtocol.JuteReader r = new ZkProtocol.JuteReader(payload, 0);
            r.readInt(); // protocolVersion
            r.readLong(); // lastZxidSeen
            int requestedTimeout = r.readInt();
            long requestedSessionId = r.readLong();
            byte[] passwd = r.readBuffer();
            if (r.remaining() > 0) {
                r.readBool(); // readOnly flag sent by 3.8 clients
            }
            ZkStore.Session session;
            if (requestedSessionId != 0) {
                session = server.store().reconnect(requestedSessionId, passwd, connection);
                if (session == null) {
                    connection.writeFrame(ZkProtocol.connectResponse(0, 0, null, false));
                    connection.closeAfterFlush();
                    return;
                }
            } else {
                session = server.store().createSession(requestedTimeout, connection);
            }
            sessionId = session.id;
            connected = true;
            connection.writeFrame(ZkProtocol.connectResponse(session.timeoutMs, session.id, session.passwd, true));
        } catch (RuntimeException e) {
            connection.close();
        }
    }

    private void handleRequest(byte[] payload) {
        if (payload.length < 8) {
            connection.close();
            return;
        }
        ZkProtocol.JuteReader r = new ZkProtocol.JuteReader(payload, 0);
        int xid = r.readInt();
        int type = r.readInt();
        if (type == ZkProtocol.OP_PING) {
            server.store().touch(sessionId);
            connection.writeFrame(ZkProtocol.reply(xid, server.store().currentZxid(), ZkProtocol.ERR_OK, null));
            return;
        }
        ZkStore.OpResult result = server.store().process(sessionId, type, r);
        long zxid = server.store().currentZxid();
        byte[] body = result.err() == ZkProtocol.ERR_OK ? result.body() : ZkProtocol.errorBody(result.err());
        connection.writeFrame(ZkProtocol.reply(xid, zxid, result.err(), body));
        server.store().dispatchEvents(result.events());
        if (result.err() == ZkProtocol.ERR_SESSION_EXPIRED && !server.store().isActive(sessionId)) {
            connected = false;
            sessionId = 0;
            connection.closeAfterFlush();
        } else if (type == ZkProtocol.OP_CLOSE_SESSION) {
            connected = false;
            sessionId = 0;
            connection.closeAfterFlush();
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        log.debug("ZooKeeper connection error: {}", cause.getMessage());
        ctx.close();
    }
}
