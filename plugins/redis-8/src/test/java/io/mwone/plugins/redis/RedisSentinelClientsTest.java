package io.mwone.plugins.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.redisson.Redisson;
import org.redisson.api.RBucket;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.StringCodec;
import org.redisson.config.Config;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisSentinelPool;

/**
 * Sentinel-mode regression: static master + replica + three sentinels; discovery via Jedis
 * sentinel commands, JedisSentinelPool and Redisson sentinel configuration.
 */
@SpringBootTest(classes = RedisTestApplication.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class RedisSentinelClientsTest {

    private static final int MASTER_PORT;
    private static final int REPLICA_PORT;
    private static final int[] SENTINEL_PORTS;

    static {
        int[] ports = TestPorts.allocate(5);
        MASTER_PORT = ports[0];
        REPLICA_PORT = ports[1];
        SENTINEL_PORTS = new int[]{ports[2], ports[3], ports[4]};
    }

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("server.port", () -> "0");
        registry.add("sim.plugins.redis-8.mode", () -> "sentinel");
        registry.add("sim.plugins.redis-8.sentinel.master-port", () -> String.valueOf(MASTER_PORT));
        registry.add("sim.plugins.redis-8.sentinel.replica-port", () -> String.valueOf(REPLICA_PORT));
        registry.add("sim.plugins.redis-8.sentinel.sentinel-ports", () -> SENTINEL_PORTS[0]
                + "," + SENTINEL_PORTS[1] + "," + SENTINEL_PORTS[2]);
        registry.add("sim.plugins.redis-8.sentinel.master-name", () -> "mymaster");
        registry.add("sim.plugins.redis-8.sentinel.quorum", () -> "2");
    }

    @Test
    void sentinelDiscoveryWorksWithJedisAndRedisson() {
        verifyRawSentinel();
        verifyJedisSentinelPool();
        verifyRedissonSentinel();
    }

    private void verifyRawSentinel() {
        try (Jedis sentinel = new Jedis("127.0.0.1", SENTINEL_PORTS[0])) {
            assertEquals("PONG", sentinel.ping());
            assertEquals(List.of("127.0.0.1", String.valueOf(MASTER_PORT)),
                    sentinel.sentinelGetMasterAddrByName("mymaster"));
            Map<String, String> master = sentinel.sentinelMaster("mymaster");
            assertEquals("mymaster", master.get("name"));
            assertEquals(String.valueOf(MASTER_PORT), master.get("port"));
            assertEquals("master", master.get("flags"));
            assertEquals("2", master.get("quorum"));
            List<Map<String, String>> replicas = sentinel.sentinelSlaves("mymaster");
            assertEquals(1, replicas.size());
            assertEquals(String.valueOf(REPLICA_PORT), replicas.get(0).get("port"));
            assertEquals(2, sentinel.sentinelSentinels("mymaster").size());
            assertTrue(sentinel.info("sentinel").contains("redis_mode:sentinel"));
            assertTrue(sentinel.info("sentinel").contains("master0:name=mymaster,status=ok,address=127.0.0.1:" + MASTER_PORT));
        }
    }

    private void verifyJedisSentinelPool() {
        Set<String> sentinels = Set.of(
                "127.0.0.1:" + SENTINEL_PORTS[0],
                "127.0.0.1:" + SENTINEL_PORTS[1],
                "127.0.0.1:" + SENTINEL_PORTS[2]);
        try (JedisSentinelPool pool = new JedisSentinelPool("mymaster", sentinels);
                Jedis jedis = pool.getResource()) {
            assertEquals("OK", jedis.set("sentinel:key", "value"));
            assertEquals("value", jedis.get("sentinel:key"));
            String info = jedis.info("replication");
            assertTrue(info.contains("role:master"), info);
            assertTrue(info.contains("connected_slaves:1"), info);
        }
        try (Jedis replica = new Jedis("127.0.0.1", REPLICA_PORT)) {
            assertEquals("value", replica.get("sentinel:key"));
            assertTrue(replica.info("replication").contains("role:slave"));
            assertEquals("OK", replica.set("sentinel:replica-key", "from-replica"));
        }
    }

    private void verifyRedissonSentinel() {
        Config config = new Config();
        config.setCodec(new StringCodec());
        config.useSentinelServers()
                .setMasterName("mymaster")
                .addSentinelAddress(
                        "redis://127.0.0.1:" + SENTINEL_PORTS[0],
                        "redis://127.0.0.1:" + SENTINEL_PORTS[1],
                        "redis://127.0.0.1:" + SENTINEL_PORTS[2]);
        RedissonClient redisson = Redisson.create(config);
        try {
            RBucket<String> bucket = redisson.getBucket("redisson:sentinel:bucket");
            bucket.set("value");
            assertEquals("value", bucket.get());
            RLock lock = redisson.getLock("redisson:sentinel:lock");
            assertTrue(lock.tryLock());
            lock.unlock();
            assertEquals("value", redisson.getBucket("sentinel:key").get());
        } finally {
            redisson.shutdown();
        }
    }
}
