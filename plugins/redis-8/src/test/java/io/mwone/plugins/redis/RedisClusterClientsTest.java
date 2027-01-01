package io.mwone.plugins.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.lettuce.core.RedisURI;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.cluster.RedisClusterClient;
import io.lettuce.core.cluster.api.StatefulRedisClusterConnection;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.redisson.Redisson;
import org.redisson.api.RBucket;
import org.redisson.api.RList;
import org.redisson.api.RLock;
import org.redisson.api.RMap;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.StringCodec;
import org.redisson.config.Config;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisCluster;
import redis.clients.jedis.exceptions.JedisDataException;

/**
 * Cluster-mode regression: three fixed-slot nodes; discovery via JedisCluster, Lettuce
 * RedisClusterClient and Redisson cluster configuration, plus MOVED/CROSSSLOT behaviour.
 */
@SpringBootTest(classes = RedisTestApplication.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class RedisClusterClientsTest {

    private static final int[] PORTS;

    static {
        PORTS = TestPorts.allocate(3);
    }

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("server.port", () -> "0");
        registry.add("sim.plugins.redis-8.mode", () -> "cluster");
        registry.add("sim.plugins.redis-8.cluster.ports", () -> PORTS[0] + "," + PORTS[1] + "," + PORTS[2]);
    }

    @Test
    void clusterDiscoveryWorksWithJedisLettuceAndRedisson() {
        verifyRawClusterNode();
        verifyJedisCluster();
        verifyLettuceCluster();
        verifyRedissonCluster();
    }

    private void verifyRawClusterNode() {
        try (Jedis node = new Jedis("127.0.0.1", PORTS[0])) {
            assertEquals("PONG", node.ping());
            String info = node.clusterInfo();
            assertTrue(info.contains("cluster_state:ok"), info);
            assertTrue(info.contains("cluster_known_nodes:3"), info);
            assertTrue(info.contains("cluster_slots_assigned:16384"), info);
            String nodes = node.clusterNodes();
            assertTrue(nodes.contains("myself,master"), nodes);
            assertTrue(nodes.contains("127.0.0.1:" + PORTS[2]), nodes);
            assertTrue(nodes.contains("0-"), nodes);
            // CROSSSLOT is returned by the server when keys hash to different slots.
            String keyA = "cross-a";
            String keyB = "cross-b";
            int guard = 0;
            while (RedisKeyUtil.slot(keyA) == RedisKeyUtil.slot(keyB)) {
                keyB = "cross-b-" + (guard++);
            }
            String crossKeyB = keyB;
            JedisDataException cross = assertThrows(JedisDataException.class, () -> node.mget(keyA, crossKeyB));
            assertTrue(cross.getMessage().startsWith("CROSSSLOT"), cross.getMessage());
            // A key whose slot is owned by another node yields MOVED with that node's address.
            String movedKey = null;
            for (int i = 0; i < 100_000 && movedKey == null; i++) {
                String candidate = "moved-key-" + i;
                int slot = RedisKeyUtil.slot(candidate);
                if (slot > 10922) {
                    movedKey = candidate;
                }
            }
            String target = movedKey;
            JedisDataException moved = assertThrows(JedisDataException.class, () -> node.set(target, "v"));
            assertTrue(moved.getMessage().startsWith("MOVED "), moved.getMessage());
            assertTrue(moved.getMessage().endsWith(":" + PORTS[2]), moved.getMessage());
        }
    }

    private void verifyJedisCluster() {
        try (JedisCluster cluster = new JedisCluster(new HostAndPort("127.0.0.1", PORTS[0]), 5000)) {
            cluster.set("jedis:cluster:a", "1");
            cluster.set("jedis:cluster:b", "2");
            assertEquals("1", cluster.get("jedis:cluster:a"));
            assertEquals("2", cluster.get("jedis:cluster:b"));
            cluster.hset("jedis:cluster:h", Map.of("f1", "v1", "f2", "v2"));
            assertEquals(Map.of("f1", "v1", "f2", "v2"), cluster.hgetAll("jedis:cluster:h"));
            cluster.set("{jedis}1", "1");
            cluster.set("{jedis}2", "2");
            assertEquals(List.of("1", "2"), cluster.mget("{jedis}1", "{jedis}2"));
            // Force cross-slot error with keys that hash to different slots.
            cluster.set("cross-slot-key", "y");
            assertThrows(Exception.class, () -> cluster.mget("{jedis}1", "cross-slot-key"));
        }
    }

    private void verifyLettuceCluster() {
        RedisClusterClient client = RedisClusterClient.create(RedisURI.create("redis://127.0.0.1:" + PORTS[0]));
        try {
            StatefulRedisClusterConnection<String, String> connection = client.connect();
            try {
                var commands = connection.sync();
                commands.set("lettuce:cluster:a", "1");
                commands.set("lettuce:cluster:b", "2");
                assertEquals("1", commands.get("lettuce:cluster:a"));
                assertEquals("2", commands.get("lettuce:cluster:b"));
                commands.hset("lettuce:cluster:h", Map.of("f1", "v1", "f2", "v2"));
                assertEquals(Map.of("f1", "v1", "f2", "v2"), commands.hgetall("lettuce:cluster:h"));
                commands.set("{lettuce}1", "1");
                commands.set("{lettuce}2", "2");
                assertEquals(List.of("1", "2"), commands.mget("{lettuce}1", "{lettuce}2").stream()
                        .map(io.lettuce.core.KeyValue::getValue).toList());
            } finally {
                connection.close();
            }
        } finally {
            client.shutdown();
        }
    }

    private void verifyRedissonCluster() {
        Config config = new Config();
        config.setCodec(new StringCodec());
        config.useClusterServers()
                .addNodeAddress(
                        "redis://127.0.0.1:" + PORTS[0],
                        "redis://127.0.0.1:" + PORTS[1],
                        "redis://127.0.0.1:" + PORTS[2]);
        RedissonClient redisson = Redisson.create(config);
        try {
            RBucket<String> bucket = redisson.getBucket("redisson:cluster:bucket");
            bucket.set("value");
            assertEquals("value", bucket.get());
            RMap<String, String> map = redisson.getMap("redisson:cluster:map");
            map.put("a", "1");
            assertEquals("1", map.get("a"));
            RLock lock = redisson.getLock("redisson:cluster:lock");
            assertTrue(lock.tryLock());
            lock.unlock();
            RList<String> list = redisson.getList("redisson:cluster:list");
            list.add("x");
            list.add("y");
            assertEquals(List.of("x", "y"), list.readAll());
            assertNotNull(redisson.getBucket("jedis:cluster:a").get());
        } finally {
            redisson.shutdown();
        }
    }
}
