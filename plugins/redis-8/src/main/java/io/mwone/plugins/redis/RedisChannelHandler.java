package io.mwone.plugins.redis;

import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * Netty handler for one Redis connection: decodes RESP commands, runs them through the
 * shared engine and writes encoded replies (including asynchronous pub/sub and blocking replies).
 */
final class RedisChannelHandler extends SimpleChannelInboundHandler<List<String>> {

    private final RedisEngine engine;
    private final RedisNode node;
    private RedisConnection connection;

    RedisChannelHandler(RedisEngine engine, RedisNode node) {
        this.engine = engine;
        this.node = node;
    }

    @Override
    public void channelActive(ChannelHandlerContext ctx) throws Exception {
        connection = new RedisConnection(engine, node, ctx.channel(), engine.nextConnectionId());
        engine.registerConnection(connection);
        super.channelActive(ctx);
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, List<String> args) {
        if (connection == null) {
            return;
        }
        RespValue reply;
        try {
            reply = engine.execute(connection, node, args);
        } catch (RuntimeException e) {
            String message = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
            message = message.replace('\r', ' ').replace('\n', ' ');
            reply = RespValue.error("ERR " + message);
        }
        if (reply != null) {
            if (connection.closeAfterReply) {
                connection.closeAfterReply = false;
                ctx.writeAndFlush(Unpooled.wrappedBuffer(reply.encode(connection.protocol)))
                        .addListener(ChannelFutureListener.CLOSE);
            } else {
                connection.send(reply);
            }
        }
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        if (connection != null) {
            engine.closeConnection(connection);
        }
        super.channelInactive(ctx);
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        if (cause instanceof RespDecoder.ProtocolException) {
            ctx.writeAndFlush(Unpooled.copiedBuffer("-ERR Protocol error: " + cause.getMessage() + "\r\n",
                    StandardCharsets.UTF_8)).addListener(ChannelFutureListener.CLOSE);
        } else {
            ctx.close();
        }
    }
}
