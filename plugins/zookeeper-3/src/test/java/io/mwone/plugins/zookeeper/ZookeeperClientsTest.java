package io.mwone.plugins.zookeeper;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.framework.recipes.cache.ChildData;
import org.apache.curator.framework.recipes.cache.CuratorCache;
import org.apache.curator.framework.recipes.cache.CuratorCacheListener;
import org.apache.curator.retry.ExponentialBackoffRetry;
import org.apache.curator.x.discovery.details.InstanceSerializer;
import org.apache.curator.x.discovery.ServiceCache;
import org.apache.curator.x.discovery.ServiceDiscovery;
import org.apache.curator.x.discovery.ServiceDiscoveryBuilder;
import org.apache.curator.x.discovery.ServiceInstance;
import org.apache.curator.x.discovery.ServiceType;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.WatchedEvent;
import org.apache.zookeeper.Watcher;
import org.apache.zookeeper.ZooDefs;
import org.apache.zookeeper.ZooKeeper;
import org.apache.zookeeper.data.Stat;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/**
 * End-to-end regression with the official ZooKeeper 3.8.8 client and Curator 5.8.0
 * ServiceDiscovery / CuratorCache against a 3-port shared simulator.
 */
@SpringBootTest(classes = ZookeeperTestApplication.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ZookeeperClientsTest {

    private static final int[] PORTS = TestPorts.allocate(3);
    private static final String CLIENT_STRING = "127.0.0.1:" + PORTS[0] + ",127.0.0.1:" + PORTS[1]
            + ",127.0.0.1:" + PORTS[2];

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("server.port", () -> "0");
        registry.add("sim.plugins.zookeeper-3.ports", () -> PORTS[0] + "," + PORTS[1] + "," + PORTS[2]);
        registry.add("sim.plugins.zookeeper-3.min-session-timeout-ms", () -> "500");
        registry.add("sim.plugins.zookeeper-3.max-session-timeout-ms", () -> "30000");
        registry.add("sim.plugins.zookeeper-3.session-sweep-interval-ms", () -> "100");
    }

    @Test
    void curatorServiceDiscoveryRegistersDiscoversAndCleansUpAcrossEnsemblePorts() throws Exception {
        String base = "/services-" + UUID.randomUUID();
        CuratorFramework observer = newClient("127.0.0.1:" + PORTS[0]);
        CuratorFramework provider = newClient("127.0.0.1:" + PORTS[1]);
        ServiceDiscovery<TestInstance> observerDiscovery = discovery(observer, base, new SimpleSerializer());
        ServiceDiscovery<TestInstance> providerDiscovery = discovery(provider, base, new SimpleSerializer());
        observerDiscovery.start();
        providerDiscovery.start();
        ServiceCache<TestInstance> cache = observerDiscovery.serviceCacheBuilder().name("orders").build();
        cache.start();
        try {
            ServiceInstance<TestInstance> a = instance("orders", "inst-a", "10.0.0.1", 8081, "a");
            ServiceInstance<TestInstance> b = instance("orders", "inst-b", "10.0.0.2", 8082, "b");
            providerDiscovery.registerService(a);
            providerDiscovery.registerService(b);
            waitUntil(() -> cache.getInstances().size() == 2, 8000,
                    "Curator ServiceCache did not observe instances from another ensemble port");
            assertEquals(2, observerDiscovery.queryForInstances("orders").size());

            providerDiscovery.unregisterService(a);
            waitUntil(() -> cache.getInstances().size() == 1, 8000,
                    "Curator ServiceCache did not observe unregister");
            assertEquals("inst-b", cache.getInstances().get(0).getId());

            // Closing the provider client closes its ZooKeeper session; its ephemeral node disappears.
            provider.close();
            waitUntil(() -> cache.getInstances().isEmpty(), 8000,
                    "ephemeral instance did not disappear after provider session close");
        } finally {
            cache.close();
            try {
                providerDiscovery.close();
            } catch (Exception ignored) {
                // The provider client was already closed above to test session-close cleanup.
            }
            observerDiscovery.close();
            observer.close();
        }
    }

    @Test
    void officialZooKeeperClientSupportsNodesSequentialAndOneShotWatches() throws Exception {
        String base = "/zk-it-" + UUID.randomUUID();
        ZooKeeper zk1 = connect("127.0.0.1:" + PORTS[2]);
        ZooKeeper zk2 = connect(CLIENT_STRING);
        try {
            zk1.create(base, "root".getBytes(StandardCharsets.UTF_8), ZooDefs.Ids.OPEN_ACL_UNSAFE,
                    CreateMode.PERSISTENT);

            String seqPath = zk1.create(base + "/seq-", "ephemeral".getBytes(StandardCharsets.UTF_8),
                    ZooDefs.Ids.OPEN_ACL_UNSAFE, CreateMode.EPHEMERAL_SEQUENTIAL);
            assertTrue(seqPath.startsWith(base + "/seq-"), seqPath);
            assertEquals(base.length() + "/seq-".length() + 10, seqPath.length(), seqPath);
            String seqName = seqPath.substring(seqPath.lastIndexOf('/') + 1);

            // Data visible from another ensemble port; setData updates version and data.
            assertEquals("root", new String(zk2.getData(base, false, null), StandardCharsets.UTF_8));
            Stat stat = zk2.setData(base, "updated".getBytes(StandardCharsets.UTF_8), 0);
            assertEquals(1, stat.getVersion());
            assertEquals("updated", new String(zk1.getData(base, false, null), StandardCharsets.UTF_8));
            List<String> children = zk2.getChildren(base, false);
            assertEquals(List.of(seqName), children);
            assertNotNull(zk2.exists(seqPath, false));

            CountDownLatch dataWatch = new CountDownLatch(1);
            List<WatchedEvent> dataEvents = new CopyOnWriteArrayList<>();
            Watcher dataWatcher = event -> {
                dataEvents.add(event);
                dataWatch.countDown();
            };
            zk2.getData(base, dataWatcher, null);
            zk1.setData(base, "changed".getBytes(StandardCharsets.UTF_8), -1);
            assertTrue(dataWatch.await(5, TimeUnit.SECONDS), "one-shot data watch did not fire");
            assertEquals(Watcher.Event.EventType.NodeDataChanged, dataEvents.get(0).getType());
            assertEquals(base, dataEvents.get(0).getPath());

            // One-shot child watch.
            CountDownLatch childWatch = new CountDownLatch(1);
            Watcher childWatcher = event -> {
                if (event.getType() == Watcher.Event.EventType.NodeChildrenChanged) {
                    childWatch.countDown();
                }
            };
            zk2.getChildren(base, childWatcher);
            zk1.create(base + "/child", "c".getBytes(StandardCharsets.UTF_8), ZooDefs.Ids.OPEN_ACL_UNSAFE,
                    CreateMode.PERSISTENT);
            assertTrue(childWatch.await(5, TimeUnit.SECONDS), "one-shot child watch did not fire");

            // Closing zk1 closes its session and removes its ephemeral sequential node.
            zk1.close();
            waitUntil(() -> {
                try {
                    return zk2.exists(seqPath, false) == null;
                } catch (Exception e) {
                    return false;
                }
            }, 8000, "ephemeral node was not removed on session close");
            assertNull(zk2.exists(seqPath, false));

            // Cleanup persistent test nodes.
            zk2.delete(base + "/child", -1);
            zk2.delete(base, -1);
        } finally {
            if (zk1.getState().isAlive()) {
                zk1.close();
            }
            zk2.close();
        }
    }

    @Test
    void curatorCacheReceivesPersistentRecursiveEvents() throws Exception {
        String base = "/cache-" + UUID.randomUUID();
        CuratorFramework client = newClient("127.0.0.1:" + PORTS[0]);
        try {
            client.create().creatingParentsIfNeeded().forPath(base);
            CuratorCache cache = CuratorCache.build(client, base);
            List<String> events = new CopyOnWriteArrayList<>();
            cache.listenable().addListener((type, oldData, data) -> {
                ChildData node = data != null ? data : oldData;
                if (node != null) {
                    events.add(type.name() + ":" + node.getPath());
                }
            });
            cache.start();
            try {
                String child = base + "/child-1";
                client.create().forPath(child, "v1".getBytes(StandardCharsets.UTF_8));
                waitUntil(() -> events.stream().anyMatch(e -> e.startsWith("NODE_CREATED:") && e.endsWith(child)),
                        8000, "CuratorCache did not receive NodeCreated for " + child);
                client.setData().forPath(child, "v2".getBytes(StandardCharsets.UTF_8));
                waitUntil(() -> events.stream().anyMatch(e -> e.startsWith("NODE_CHANGED:") && e.endsWith(child)),
                        8000, "CuratorCache did not receive NodeDataChanged for " + child);
                client.delete().forPath(child);
                waitUntil(() -> events.stream().anyMatch(e -> e.startsWith("NODE_DELETED:") && e.endsWith(child)),
                        8000, "CuratorCache did not receive NodeDeleted for " + child);
            } finally {
                cache.close();
            }
        } finally {
            client.close();
        }
    }

    @Test
    void fourLetterHealthCommandsRespond() throws Exception {
        assertTrue(fourLetter(PORTS[0], "ruok").startsWith("imok"));
        String srvr = fourLetter(PORTS[0], "srvr");
        assertTrue(srvr.contains("Zookeeper version: 3.8.8-mw-in-one"), srvr);
        String mntr = fourLetter(PORTS[0], "mntr");
        assertTrue(mntr.contains("zk_version\t3.8.8-mw-in-one"), mntr);
        assertTrue(fourLetter(PORTS[0], "isro").startsWith("imok"));
    }

    private static String fourLetter(int port, String cmd) throws IOException {
        try (Socket socket = new Socket("127.0.0.1", port)) {
            socket.setSoTimeout(5000);
            OutputStream out = socket.getOutputStream();
            out.write(cmd.getBytes(StandardCharsets.US_ASCII));
            out.flush();
            InputStream in = socket.getInputStream();
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    private static CuratorFramework newClient(String connectString) throws Exception {
        CuratorFramework client = CuratorFrameworkFactory.newClient(connectString, 4000, 2000,
                new ExponentialBackoffRetry(100, 5));
        client.start();
        if (!client.blockUntilConnected(8, TimeUnit.SECONDS)) {
            client.close();
            throw new IllegalStateException("Curator client did not connect to " + connectString);
        }
        return client;
    }

    private static ServiceDiscovery<TestInstance> discovery(CuratorFramework client, String base,
                                                            InstanceSerializer<TestInstance> serializer) {
        return ServiceDiscoveryBuilder.builder(TestInstance.class)
                .client(client)
                .basePath(base)
                .serializer(serializer)
                .build();
    }

    private static ServiceInstance<TestInstance> instance(String name, String id, String address, int port,
                                                           String value) throws Exception {
        return ServiceInstance.<TestInstance>builder()
                .name(name)
                .id(id)
                .address(address)
                .port(port)
                .payload(new TestInstance(value))
                .serviceType(ServiceType.DYNAMIC)
                .build();
    }

    private static ZooKeeper connect(String connectString) throws Exception {
        CountDownLatch connected = new CountDownLatch(1);
        Watcher watcher = event -> {
            if (event.getState() == Watcher.Event.KeeperState.SyncConnected) {
                connected.countDown();
            }
        };
        ZooKeeper zk = new ZooKeeper(connectString, 4000, watcher);
        if (!connected.await(8, TimeUnit.SECONDS) && !zk.getState().isConnected()) {
            zk.close();
            throw new IllegalStateException("ZooKeeper client did not connect to " + connectString);
        }
        return zk;
    }

    private static void waitUntil(BooleanSupplier condition, long timeoutMs, String message) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(50);
        }
        if (!condition.getAsBoolean()) {
            throw new AssertionError(message);
        }
    }

    public static final class TestInstance implements java.io.Serializable {
        public String value;

        public TestInstance() {
        }

        public TestInstance(String value) {
            this.value = value;
        }
    }

    /**
     * Small self-contained serializer so the test does not depend on Jackson 2 or Java serialization
     * details of the Curator payload class.
     */
    static final class SimpleSerializer implements InstanceSerializer<TestInstance> {
        @Override
        public byte[] serialize(ServiceInstance<TestInstance> instance) {
            String s = instance.getName() + "\n" + instance.getId() + "\n" + instance.getAddress() + "\n"
                    + instance.getPort() + "\n" + instance.getPayload().value;
            return s.getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public ServiceInstance<TestInstance> deserialize(byte[] bytes) {
            String[] p = new String(bytes, StandardCharsets.UTF_8).split("\n", -1);
            return new ServiceInstance<>(p[0], p[1], p[2], Integer.valueOf(p[3]), null,
                    new TestInstance(p[4]), System.currentTimeMillis(), ServiceType.DYNAMIC, null, true);
        }
    }
}
