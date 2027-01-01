package io.mwone.plugins.redis;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Pub/Sub commands. RESP2 uses ordinary arrays for confirmations and messages; RESP3 uses
 * push frames.
 */
final class PubSubCommands {

    private PubSubCommands() {
    }

    static RespValue handle(Cmd c) {
        switch (c.cmd()) {
            case "SUBSCRIBE":
                return subscribe(c, true);
            case "PSUBSCRIBE":
                return subscribe(c, false);
            case "UNSUBSCRIBE":
                return unsubscribe(c, true);
            case "PUNSUBSCRIBE":
                return unsubscribe(c, false);
            case "PUBLISH":
                if (c.size() != 3) {
                    return c.wrongArity();
                }
                return RespValue.integer(c.engine.publish(c.arg(1), c.arg(2)));
            case "PUBSUB":
                return pubsub(c);
            default:
                return null;
        }
    }

    private static RespValue subscribe(Cmd c, boolean channel) {
        if (c.size() < 2) {
            return c.wrongArity();
        }
        for (int i = 1; i < c.size(); i++) {
            if (channel) {
                c.engine.subscribeChannel(c.conn, c.arg(i));
            } else {
                c.engine.subscribePattern(c.conn, c.arg(i));
            }
            sendConfirmation(c, channel ? "subscribe" : "psubscribe", c.arg(i));
        }
        return RespValue.noReply();
    }

    private static RespValue unsubscribe(Cmd c, boolean channel) {
        if (c.size() > 1) {
            for (int i = 1; i < c.size(); i++) {
                if (channel) {
                    c.engine.unsubscribeChannel(c.conn, c.arg(i));
                } else {
                    c.engine.unsubscribePattern(c.conn, c.arg(i));
                }
                sendConfirmation(c, channel ? "unsubscribe" : "punsubscribe", c.arg(i));
            }
            return RespValue.noReply();
        }
        List<String> current = new ArrayList<>(channel ? c.conn.channels : c.conn.patterns);
        if (current.isEmpty()) {
            sendConfirmation(c, channel ? "unsubscribe" : "punsubscribe", null);
            return RespValue.noReply();
        }
        for (String name : current) {
            if (channel) {
                c.engine.unsubscribeChannel(c.conn, name);
            } else {
                c.engine.unsubscribePattern(c.conn, name);
            }
            sendConfirmation(c, channel ? "unsubscribe" : "punsubscribe", name);
        }
        return RespValue.noReply();
    }

    private static void sendConfirmation(Cmd c, String type, String name) {
        List<RespValue> items = List.of(RespValue.bulk(type),
                name == null ? RespValue.nullBulk() : RespValue.bulk(name),
                RespValue.integer(c.conn.subscriptionCount()));
        c.conn.send(c.conn.protocol >= 3 ? RespValue.push(items) : RespValue.array(items));
    }

    private static RespValue pubsub(Cmd c) {
        if (c.size() < 2) {
            return c.wrongArity();
        }
        String sub = c.arg(1).toUpperCase(Locale.ROOT);
        switch (sub) {
            case "CHANNELS": {
                String pattern = c.size() >= 3 ? c.arg(2) : "*";
                List<RespValue> result = new ArrayList<>();
                for (String channel : c.engine.activeChannels()) {
                    if (RedisKeyUtil.globMatch(pattern, channel)) {
                        result.add(RespValue.bulk(channel));
                    }
                }
                return RespValue.array(result);
            }
            case "NUMSUB": {
                Map<String, RespValue> result = new LinkedHashMap<>();
                for (int i = 2; i < c.size(); i++) {
                    result.put(c.arg(i), RespValue.integer(c.engine.channelSubscriberCount(c.arg(i))));
                }
                return RespValue.map(result);
            }
            case "NUMPAT":
                return RespValue.integer(c.engine.patternSubscriptionCount());
            case "SHARDCHANNELS":
            case "SHARDNUMSUB":
                return c.error("ERR PUBSUB " + sub + " is not supported by mw-in-one");
            default:
                return c.error("ERR unknown subcommand '" + sub.toLowerCase(Locale.ROOT) + "'. Try PUBSUB HELP.");
        }
    }
}
