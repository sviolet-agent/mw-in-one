package io.mwone.plugins.apollo;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import com.ctrip.framework.apollo.Config;
import com.ctrip.framework.apollo.ConfigFile;
import com.ctrip.framework.apollo.ConfigService;
import com.ctrip.framework.apollo.core.enums.ConfigFileFormat;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.env.Environment;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import tools.jackson.databind.ObjectMapper;

/**
 * End-to-end regression with the official Apollo Java client (apollo-client 2.6.0): meta
 * discovery, properties loading, long-polling config updates and YAML file namespaces.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ApolloClientE2ETest {

    private static final int CONFIG_PORT;
    private static final int ADMIN_PORT;
    private static final Path DATA_DIR;

    static {
        int[] ports = TestPorts.allocate(2);
        CONFIG_PORT = ports[0];
        ADMIN_PORT = ports[1];
        DATA_DIR = tempDir();
        // The Apollo client reads these from JVM system properties; they must be set before
        // the client's static singletons are initialized.
        System.setProperty("app.id", "apollo-e2e-app");
        System.setProperty("apollo.meta", "http://127.0.0.1:" + CONFIG_PORT);
        System.setProperty("env", "DEV");
        System.setProperty("apollo.cache-dir", System.getProperty("java.io.tmpdir"));
    }

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("server.port", () -> "0");
        registry.add("sim.plugins.apollo-3.data-dir", () -> DATA_DIR.toString());
        registry.add("sim.plugins.apollo-3.config-service-ports", () -> String.valueOf(CONFIG_PORT));
        registry.add("sim.plugins.apollo-3.admin-service-ports", () -> String.valueOf(ADMIN_PORT));
        registry.add("sim.plugins.apollo-3.long-poll-timeout-ms", () -> "1500");
    }

    private static Path tempDir() {
        try {
            return Files.createTempDirectory("mw-apollo-e2e-test-");
        } catch (java.io.IOException e) {
            throw new IllegalStateException(e);
        }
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
    void officialClientReadsConfigReceivesLongPollUpdatesAndReadsYamlFiles() throws Exception {
        // 1. Publish an initial properties namespace; the client discovers the Config Service
        //    through the meta endpoint and loads the values.
        publish("apollo-e2e-app", "default", "application", "greeting=hello\nlang=java\n");
        Config config = ConfigService.getConfig("application");
        assertEquals("hello", config.getProperty("greeting", null));
        assertEquals("java", config.getProperty("lang", null));

        // 2. Register a change listener, publish an update, and wait for long-poll delivery.
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<String> observed = new AtomicReference<>();
        config.addChangeListener(event -> {
            if (event.isChanged("greeting")) {
                observed.set(config.getProperty("greeting", null));
                latch.countDown();
            }
        });
        publish("apollo-e2e-app", "default", "application", "greeting=world\nlang=java\n");
        assertTrue(latch.await(15, TimeUnit.SECONDS), "Apollo client did not receive the long-poll update");
        assertEquals("world", observed.get());
        assertEquals("world", config.getProperty("greeting", null));

        // 3. YAML file namespace: content is served through configurations.content, including
        //    subsequent updates.
        String yaml = "server:\n  name: demo\n  port: 9090\n";
        publish("apollo-e2e-app", "default", "e2e.yaml", yaml);
        ConfigFile configFile = ConfigService.getConfigFile("e2e", ConfigFileFormat.YAML);
        assertEquals(yaml, configFile.getContent());
        assertTrue(configFile.hasContent());

        CountDownLatch fileLatch = new CountDownLatch(1);
        configFile.addChangeListener(event -> fileLatch.countDown());
        String updatedYaml = "server:\n  name: updated\n  port: 9091\n";
        publish("apollo-e2e-app", "default", "e2e.yaml", updatedYaml);
        assertTrue(fileLatch.await(15, TimeUnit.SECONDS), "Apollo client did not receive the YAML update");
        assertEquals(updatedYaml, configFile.getContent());
    }

    private void publish(String appId, String cluster, String namespace, String content) throws Exception {
        String body = mapper.writeValueAsString(Map.of("content", content));
        URI uri = URI.create("http://127.0.0.1:" + indexPort + "/api/plugins/apollo-3/configs/"
                + URLEncoder.encode(appId, StandardCharsets.UTF_8) + "/"
                + URLEncoder.encode(cluster, StandardCharsets.UTF_8) + "/"
                + URLEncoder.encode(namespace, StandardCharsets.UTF_8));
        HttpRequest request = HttpRequest.newBuilder(uri)
                .timeout(Duration.ofSeconds(5))
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8))
                .build();
        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
        assertEquals(200, response.statusCode(), response.body());
    }
}
