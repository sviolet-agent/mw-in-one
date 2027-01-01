package io.mwone.plugins.redis;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.lettuce.core.RedisClient;
import io.lettuce.core.ScoredValue;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import io.lettuce.core.pubsub.RedisPubSubAdapter;
import io.lettuce.core.pubsub.StatefulRedisPubSubConnection;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.redisson.Redisson;
import org.redisson.api.RAtomicLong;
import org.redisson.api.RBucket;
import org.redisson.api.RList;
import org.redisson.api.RLock;
import org.redisson.api.RMap;
import org.redisson.api.RMapCache;
import org.redisson.api.RQueue;
import org.redisson.api.RSet;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.StringCodec;
import org.redisson.config.Config;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.Transaction;
import redis.clients.jedis.params.ScanParams;
import redis.clients.jedis.params.SetParams;
import redis.clients.jedis.resps.ScanResult;
import redis.clients.jedis.util.KeyValue;

/**
 * Standalone-mode regression with the three official clients: Jedis 8.0.2, Lettuce 7.8.0 and
 * Redisson 4.9.0.
 */
@SpringBootTest(classes = RedisTestApplication.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class RedisStandaloneClientsTest {

    private static final int PORT;

    static {
        PORT = TestPorts.allocate(1)[0];
    }

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("server.port", () -> "0");
        registry.add("sim.plugins.redis-8.mode", () -> "standalone");
        registry.add("sim.plugins.redis-8.port", () -> String.valueOf(PORT));
    }

    @Test
    void jedisLettuceAndRedissonWorkAgainstStandaloneSimulator() throws Exception {
        verifyJedis();
        verifyLettuce();
        verifyRedisson();
    }

    private void verifyJedis() throws Exception {
        try (Jedis jedis = new Jedis("127.0.0.1", PORT)) {
            assertEquals("PONG", jedis.ping());
            assertEquals("OK", jedis.set("k", "v"));
            assertEquals("v", jedis.get("k"));

            byte[] binary = new byte[]{0, 1, 2, 3, (byte) 0xFF, (byte) 0xFE};
            jedis.set("bin".getBytes(StandardCharsets.ISO_8859_1), binary);
            assertArrayEquals(binary, jedis.get("bin".getBytes(StandardCharsets.ISO_8859_1)));

            assertEquals("OK", jedis.setex("ttl", 5, "x"));
            long ttl = jedis.ttl("ttl");
            assertTrue(ttl >= 1 && ttl <= 5, "ttl=" + ttl);
            assertTrue(jedis.pttl("ttl") > 0);
            assertEquals(1L, jedis.incr("counter"));
            assertEquals(3L, jedis.incrBy("counter", 2));
            assertEquals("3", jedis.get("counter"));

            assertEquals(1L, jedis.hset("h", "f1", "v1"));
            assertEquals(1L, jedis.hset("h", Map.of("f2", "v2")));
            assertEquals(Map.of("f1", "v1", "f2", "v2"), jedis.hgetAll("h"));
            assertEquals("v1", jedis.hget("h", "f1"));
            assertEquals(2L, jedis.hlen("h"));

            assertEquals(3L, jedis.rpush("l", "a", "b", "c"));
            assertEquals(List.of("a", "b", "c"), jedis.lrange("l", 0, -1));
            assertEquals("c", jedis.rpop("l"));
            assertEquals(2L, jedis.llen("l"));

            assertEquals(2L, jedis.sadd("s", "x", "y"));
            assertEquals(Set.of("x", "y"), jedis.smembers("s"));
            assertTrue(jedis.sismember("s", "x"));

            assertEquals(1L, jedis.zadd("z", 1.5, "m1"));
            assertEquals(1L, jedis.zadd("z", Map.of("m2", 2.5)));
            assertEquals(Set.of("m1", "m2"), Set.copyOf(jedis.zrangeByScore("z", 0, 3)));
            assertEquals(0L, jedis.zrank("z", "m1"));
            assertEquals(1L, jedis.zrank("z", "m2"));
            assertEquals(2.5, jedis.zscore("z", "m2"), 0.0001);

            ScanResult<String> scan = jedis.scan("0", new ScanParams().match("k*").count(100));
            assertEquals(List.of("k"), scan.getResult());

            Transaction tx = jedis.multi();
            tx.set("tx1", "a");
            tx.set("tx2", "b");
            List<Object> results = tx.exec();
            assertEquals(2, results.size());
            assertEquals("a", jedis.get("tx1"));
            assertEquals("b", jedis.get("tx2"));

            Object eval = jedis.eval("return redis.call('set', KEYS[1], ARGV[1])", List.of("luak"), List.of("luav"));
            assertEquals("OK", String.valueOf(eval));
            assertEquals("luav", jedis.get("luak"));
            String script = "local s = struct.pack('dLc0', 1.5, string.len(ARGV[1]), ARGV[1]); "
                    + "local t, v = struct.unpack('dLc0', s); return {tostring(v), cjson.encode(cjson.decode('{\"a\":1}'))}";
            Object structEval = jedis.eval(script, List.of(), List.of("hello"));
            assertEquals(List.of("hello", "{\"a\":1}"), structEval);

            String sha = jedis.scriptLoad("return redis.call('incr', KEYS[1])");
            assertEquals(1L, ((Number) jedis.evalsha(sha, List.of("cnt"), List.of())).longValue());
            assertEquals(2L, ((Number) jedis.evalsha(sha, List.of("cnt"), List.of())).longValue());
            assertEquals("ERR Error running script", errorPrefix(jedis, "return redis.call('get', 'counter', 'extra')"));

            assertEquals("none", jedis.type("missing-key"));
            assertNull(jedis.get("missing-key"));
            assertEquals(Set.of("k"), Set.copyOf(jedis.keys("k")));

            // Blocking list pop served asynchronously from another connection.
            Thread pusher = new Thread(() -> {
                try {
                    Thread.sleep(200);
                    try (Jedis other = new Jedis("127.0.0.1", PORT)) {
                        other.rpush("blocking:list", "item");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            pusher.start();
            assertEquals(List.of("blocking:list", "item"), jedis.blpop(5, "blocking:list"));
            pusher.join(5000);
            KeyValue<String, String> timedOut = jedis.blpop(0.2, "blocking:missing");
            assertNull(timedOut);

            // OPTIONS, ranges, bits, expiry and RESP2 pub/sub.
            assertEquals("OK", jedis.set("opt", "v", SetParams.setParams().nx()));
            assertNull(jedis.set("opt", "v2", SetParams.setParams().nx()));
            assertEquals("OK", jedis.set("opt", "v3", SetParams.setParams().xx()));
            assertEquals("v3", jedis.get("opt"));
            assertEquals(1L, jedis.del("opt"));
            assertEquals(-2L, jedis.ttl("opt"));
            assertEquals("OK", jedis.setex("expiring", 1, "x"));
            assertEquals(1L, jedis.expire("expiring", 1));
            jedis.pexpire("expiring", 50);
            Thread.sleep(120);
            assertNull(jedis.get("expiring"));
            assertFalse(jedis.exists("expiring"));
            assertEquals("OK", jedis.mset("m1", "a", "m2", "b"));
            assertEquals(Arrays.asList("a", "b", null), jedis.mget("m1", "m2", "m3"));
            jedis.set("range", "Hello World");
            assertEquals("llo", jedis.getrange("range", 2, 4));
            assertEquals(11L, jedis.setrange("range", 6, "Redis"));
            assertEquals("Hello Redis", jedis.get("range"));
            assertFalse(jedis.setbit("bits", 7, true));
            assertTrue(jedis.getbit("bits", 7));
            assertEquals(1L, jedis.bitcount("bits"));
            jedis.hset("scanhash", Map.of("a1", "1", "a2", "2", "b1", "3"));
            ScanResult<Map.Entry<String, String>> hscan = jedis.hscan("scanhash", "0", new ScanParams().match("a*").count(100));
            assertEquals(2, hscan.getResult().size());
            jedis.sadd("scanset", "s1", "s2");
            assertEquals(2, jedis.sscan("scanset", "0", new ScanParams().match("s*").count(100)).getResult().size());
            jedis.zadd("scanzset", Map.of("z1", 1.0, "z2", 2.0));
            assertEquals(2, jedis.zscan("scanzset", "0", new ScanParams().count(100)).getResult().size());
            jedis.zadd("zrange", Map.of("one", 1.0, "two", 2.0, "three", 3.0));
            assertEquals(List.of("two", "three"), jedis.zrangeByScore("zrange", "(1.0", "+inf"));
            assertEquals(List.of("three", "two"), jedis.zrevrangeByScore("zrange", 3.0, 2.0));
            assertEquals(List.of("two"), jedis.zrangeByScore("zrange", 1.0, 3.0, 1, 1));

            CountDownLatch jedisMessage = new CountDownLatch(1);
            AtomicReference<String> jedisReceived = new AtomicReference<>();
            Thread subscriberThread = new Thread(() -> {
                try (Jedis subscriber = new Jedis("127.0.0.1", PORT)) {
                    subscriber.subscribe(new redis.clients.jedis.JedisPubSub() {
                        @Override
                        public void onMessage(String channel, String message) {
                            if ("jedis:channel".equals(channel)) {
                                jedisReceived.set(message);
                                jedisMessage.countDown();
                                unsubscribe(channel);
                            }
                        }
                    }, "jedis:channel");
                }
            });
            subscriberThread.start();
            Thread.sleep(300);
            assertEquals(1L, jedis.publish("jedis:channel", "hello-resp2"));
            assertTrue(jedisMessage.await(5, TimeUnit.SECONDS), "RESP2 pub/sub message was not delivered");
            assertEquals("hello-resp2", jedisReceived.get());
            subscriberThread.join(5000);
        }
    }

    private static String errorPrefix(Jedis jedis, String script) {
        try {
            jedis.eval(script, List.of(), List.of());
            return "no error";
        } catch (RuntimeException e) {
            String message = e.getMessage() == null ? "" : e.getMessage();
            return message.startsWith("ERR Error running script") ? "ERR Error running script" : message;
        }
    }

    private void verifyLettuce() throws Exception {
        RedisClient client = RedisClient.create("redis://127.0.0.1:" + PORT);
        try {
            try (StatefulRedisConnection<String, String> connection = client.connect()) {
                RedisCommands<String, String> commands = connection.sync();
                assertEquals("PONG", commands.ping());
                commands.set("lettuce:k", "v");
                assertEquals("v", commands.get("lettuce:k"));
                commands.hset("lettuce:h", Map.of("a", "1", "b", "2"));
                assertEquals(Map.of("a", "1", "b", "2"), commands.hgetall("lettuce:h"));
                commands.sadd("lettuce:s", "x", "y");
                assertEquals(Set.of("x", "y"), commands.smembers("lettuce:s"));
                commands.zadd("lettuce:z", 1.0, "one");
                commands.zadd("lettuce:z", 2.0, "two");
                List<ScoredValue<String>> scored = commands.zrangeWithScores("lettuce:z", 0, -1);
                assertEquals(2, scored.size());
                assertEquals("one", scored.get(0).getValue());
                assertEquals(1.0, scored.get(0).getScore(), 0.0001);
                assertEquals(List.of("one", "two"), commands.zrange("lettuce:z", 0, -1));
                assertNull(commands.get("lettuce:missing"));
                Long scriptCount = commands.eval("return redis.call('incr', KEYS[1])",
                        io.lettuce.core.ScriptOutputType.INTEGER, "lettuce:cnt");
                assertEquals(1L, scriptCount);
            }
            // RESP3 pub/sub: messages arrive as push frames.
            StatefulRedisPubSubConnection<String, String> subscriber = client.connectPubSub();
            CountDownLatch latch = new CountDownLatch(1);
            AtomicReference<String> received = new AtomicReference<>();
            subscriber.addListener(new RedisPubSubAdapter<String, String>() {
                @Override
                public void message(String channel, String message) {
                    if ("lettuce:channel".equals(channel)) {
                        received.set(message);
                        latch.countDown();
                    }
                }
            });
            subscriber.sync().subscribe("lettuce:channel");
            try (StatefulRedisConnection<String, String> publisher = client.connect()) {
                assertEquals(1L, publisher.sync().publish("lettuce:channel", "hello"));
            }
            assertTrue(latch.await(5, TimeUnit.SECONDS), "pub/sub message was not delivered");
            assertEquals("hello", received.get());
            subscriber.close();
        } finally {
            client.shutdown();
        }
    }

    private void verifyRedisson() {
        Config config = new Config();
        config.setCodec(new StringCodec());
        config.useSingleServer().setAddress("redis://127.0.0.1:" + PORT);
        RedissonClient redisson = Redisson.create(config);
        try {
            RBucket<String> bucket = redisson.getBucket("redisson:bucket");
            bucket.set("value");
            assertEquals("value", bucket.get());

            RMap<String, String> map = redisson.getMap("redisson:map");
            map.put("a", "1");
            map.put("b", "2");
            assertEquals("1", map.get("a"));
            assertEquals(2, map.size());

            RMapCache<String, String> mapCache = redisson.getMapCache("redisson:mapcache");
            mapCache.put("cached", "value", 30, TimeUnit.SECONDS, 1, TimeUnit.SECONDS);
            assertEquals("value", mapCache.get("cached"));
            mapCache.remove("cached");

            RLock lock = redisson.getLock("redisson:lock");
            assertTrue(lock.tryLock());
            assertTrue(lock.isLocked());
            lock.unlock();

            RList<String> list = redisson.getList("redisson:list");
            list.add("x");
            list.add("y");
            assertEquals(List.of("x", "y"), list.readAll());

            RQueue<String> queue = redisson.getQueue("redisson:queue");
            queue.add("q1");
            assertEquals("q1", queue.poll());

            RAtomicLong counter = redisson.getAtomicLong("redisson:counter");
            assertEquals(1L, counter.incrementAndGet());

            RSet<String> set = redisson.getSet("redisson:set");
            set.add("s1");
            assertTrue(set.contains("s1"));
        } finally {
            redisson.shutdown();
        }
        // Default Redisson codec (binary values) must round-trip through the simulator as well.
        Config defaultConfig = new Config();
        defaultConfig.useSingleServer().setAddress("redis://127.0.0.1:" + PORT);
        RedissonClient defaultCodecClient = Redisson.create(defaultConfig);
        try {
            RBucket<String> bucket = defaultCodecClient.getBucket("redisson:default-codec");
            bucket.set("hello-default-codec");
            assertEquals("hello-default-codec", bucket.get());
        } finally {
            defaultCodecClient.shutdown();
        }
    }
}
