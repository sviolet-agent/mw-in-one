package io.mwone.plugins.zookeeper;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.retry.ExponentialBackoffRetry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.env.Environment;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.Watcher;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * Index-port ZooKeeper management API regression (tree inspection/delete, watcher wakeup, docs/OpenAPI).
 */
@SpringBootTest(classes = ZookeeperTestApplication.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ZookeeperManagementApiTest {

    private static final int[] PORTS = TestPorts.allocate(3);

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("server.port", () -> "0");
        registry.add("sim.plugins.zookeeper-3.ports", () -> PORTS[0] + "," + PORTS[1] + "," + PORTS[2]);
    }

    @Autowired
    private Environment environment;

    private int indexPort;
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private final ObjectMapper mapper = new ObjectMapper();

    @BeforeEach
    void setUp() {
        indexPort = Integer.parseInt(environment.getProperty("local.server.port"));
    }

    @Test
    void treeInspectionAndSubtreeDeleteWakeWatchersAndCleanEphemerals() throws Exception {
        String base = "/mgmt-" + Long.toString(System.nanoTime(), 36);
        CuratorFramework client = CuratorFrameworkFactory.builder()
                .connectString("127.0.0.1:" + PORTS[0])
                .retryPolicy(new ExponentialBackoffRetry(100, 3))
                .build();
        client.start();
        try {
            assertTrue(client.blockUntilConnected(5, TimeUnit.SECONDS));
            client.create().forPath(base, "root".getBytes(StandardCharsets.UTF_8));
            client.create().forPath(base + "/child", "child-data".getBytes(StandardCharsets.UTF_8));
            client.create().forPath(base + "/child/grand", new byte[0]);
            client.create().withMode(CreateMode.EPHEMERAL).forPath(base + "/eph",
                    "ephemeral".getBytes(StandardCharsets.UTF_8));

            HttpResponse<String> treeResponse = get("/api/plugins/zookeeper-3/tree?path=" + base);
            assertEquals(200, treeResponse.statusCode(), treeResponse.body());
            JsonNode tree = mapper.readTree(treeResponse.body());
            assertEquals(base, tree.get("path").asString());
            assertEquals("root", tree.get("data").asString());
            assertEquals(Base64.getEncoder().encodeToString("root".getBytes(StandardCharsets.UTF_8)),
                    tree.get("dataBase64").asString());
            assertEquals(base + "/child", tree.get("children").get(0).get("path").asString());
            assertEquals(base + "/eph", tree.get("children").get(1).get("path").asString());
            assertTrue(tree.get("children").get(1).get("ephemeral").asBoolean());
            assertEquals(tree.get("children").get(0).get("path").asString() + "/grand",
                    tree.get("children").get(0).get("children").get(0).get("path").asString());

            HttpResponse<String> missing = get("/api/plugins/zookeeper-3/tree?path=" + base + "-missing");
            assertEquals(404, missing.statusCode(), missing.body());
            assertEquals("not_found", mapper.readTree(missing.body()).get("code").asString());
            HttpResponse<String> badPath = get("/api/plugins/zookeeper-3/tree?path=not-a-path");
            assertEquals(400, badPath.statusCode(), badPath.body());
            assertEquals("bad_request", mapper.readTree(badPath.body()).get("code").asString());

            // A one-shot exists watch on the subtree root must receive NodeDeleted from management delete
            CountDownLatch deleted = new CountDownLatch(1);
            AtomicBoolean nodeDeleted = new AtomicBoolean(false);
            client.checkExists().usingWatcher((Watcher) event -> {
                if (event.getType() == Watcher.Event.EventType.NodeDeleted) {
                    nodeDeleted.set(true);
                    deleted.countDown();
                }
            }).forPath(base);

            HttpResponse<String> deleteTree = delete("/api/plugins/zookeeper-3/tree?path=" + base);
            assertEquals(200, deleteTree.statusCode(), deleteTree.body());
            JsonNode deleteBody = mapper.readTree(deleteTree.body());
            assertEquals(4, deleteBody.get("deleted").asInt());
            assertEquals(base, deleteBody.get("paths").get(3).asString());
            assertTrue(deleted.await(5, TimeUnit.SECONDS), "watcher was not notified by management delete");
            assertTrue(nodeDeleted.get());
            assertEquals(null, client.checkExists().forPath(base));

            // Idempotent delete of a missing path
            HttpResponse<String> missingDelete = delete("/api/plugins/zookeeper-3/tree?path=" + base);
            assertEquals(200, missingDelete.statusCode(), missingDelete.body());
            assertEquals(0, mapper.readTree(missingDelete.body()).get("deleted").asInt());
            assertEquals(0, mapper.readTree(missingDelete.body()).get("paths").size());

            // Deleting "/" keeps the root node but removes all other nodes
            client.create().forPath("/keep-" + Long.toString(System.nanoTime(), 36));
            assertTrue(mapper.readTree(delete("/api/plugins/zookeeper-3/tree?path=/").body())
                    .get("deleted").asInt() >= 1);
            HttpResponse<String> root = get("/api/plugins/zookeeper-3/tree?path=/");
            assertEquals(200, root.statusCode(), root.body());
            JsonNode rootTree = mapper.readTree(root.body());
            assertEquals("/", rootTree.get("path").asString());
            assertEquals(0, rootTree.get("children").size());

            JsonNode openapi = mapper.readTree(get("/api/openapi.json").body());
            JsonNode schemas = openapi.get("components").get("schemas");
            assertNotNull(schemas.get("ErrorResponse"));
            assertNotNull(schemas.get("ZookeeperTree"));
            JsonNode treeOp = openapi.get("paths").get("/api/plugins/zookeeper-3/tree").get("get");
            assertEquals("#/components/schemas/ZookeeperTree",
                    treeOp.get("responses").get("200").get("content").get("application/json")
                            .get("schema").get("$ref").asString());
            assertEquals("#/components/schemas/ErrorResponse",
                    treeOp.get("responses").get("404").get("content").get("application/json")
                            .get("schema").get("$ref").asString());
            String llms = get("/llms.txt").body();
            assertTrue(llms.contains("DELETE /api/plugins/zookeeper-3/tree"));
            assertTrue(llms.contains("GET /api/plugins/zookeeper-3/tree"));
        } finally {
            client.close();
        }
    }

    private HttpResponse<String> get(String path) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + indexPort + path))
                .timeout(Duration.ofSeconds(5)).GET().build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> delete(String path) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + indexPort + path))
                .timeout(Duration.ofSeconds(5)).DELETE().build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }
}
