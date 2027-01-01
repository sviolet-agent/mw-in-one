package io.mwone.plugins.apollo;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import com.ctrip.framework.apollo.Config;
import com.ctrip.framework.apollo.ConfigService;
import com.ctrip.framework.apollo.enums.ConfigSourceType;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import tools.jackson.databind.ObjectMapper;

/**
 * Reproduces the Spring Boot 4 bootstrap path used by typical Apollo applications:
 * {@code app.id}, {@code apollo.meta}, {@code apollo.bootstrap.*} live in the Spring
 * environment and a bean calls {@code ConfigService.getConfig(namespace)} during startup.
 */
@SpringBootTest(classes = ApolloTestApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ApolloSpringBootstrapE2ETest {

    private static final int CONFIG_PORT;
    private static final int ADMIN_PORT;
    private static final Path DATA_DIR;

    static {
        int[] ports = TestPorts.allocate(2);
        CONFIG_PORT = ports[0];
        ADMIN_PORT = ports[1];
        DATA_DIR = tempDir();
    }

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("server.port", () -> "0");
        registry.add("sim.plugins.apollo-3.data-dir", () -> DATA_DIR.toString());
        registry.add("sim.plugins.apollo-3.config-service-ports", () -> String.valueOf(CONFIG_PORT));
        registry.add("sim.plugins.apollo-3.admin-service-ports", () -> String.valueOf(ADMIN_PORT));
        registry.add("sim.plugins.apollo-3.long-poll-timeout-ms", () -> "1500");
    }

    @Autowired
    private Environment environment;

    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void springBootstrapLoadsNamespaceWithMetaFromSpringEnvironment() throws Exception {
        int indexPort = Integer.parseInt(environment.getProperty("local.server.port"));
        publish(indexPort, "sample", "default", "application", "prefix1.aaa=wow!!");

        ConfigurableApplicationContext app = new SpringApplicationBuilder(BootstrapSampleApp.class)
                .web(WebApplicationType.NONE)
                .properties(
                        "app.id=sample",
                        "apollo.meta=http://127.0.0.1:" + CONFIG_PORT,
                        "apollo.bootstrap.enabled=true",
                        "apollo.bootstrap.eagerLoad.enabled=true",
                        "apollo.bootstrap.namespaces=application",
                        "apollo.cache-dir=" + DATA_DIR.resolve("client-cache"),
                        "spring.main.banner-mode=off")
                .run();
        try {
            SampleRefreshable bean = app.getBean(SampleRefreshable.class);
            assertEquals("wow!!", bean.get("aaa"));
            Config config = ConfigService.getConfig("application");
            assertNotEquals(ConfigSourceType.NONE, config.getSourceType());
            assertEquals("wow!!", config.getProperty("prefix1.aaa", null));
            assertEquals("wow!!", app.getEnvironment().getProperty("prefix1.aaa"));
        } finally {
            app.close();
        }
    }

    private void publish(int indexPort, String appId, String cluster, String namespace, String content)
            throws Exception {
        String body = mapper.writeValueAsString(Map.of("content", content));
        URI uri = URI.create("http://127.0.0.1:" + indexPort + "/api/plugins/apollo-3/configs/"
                + appId + "/" + cluster + "/" + namespace);
        HttpRequest request = HttpRequest.newBuilder(uri)
                .timeout(Duration.ofSeconds(5))
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString(body))
                .build();
        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
        assertEquals(200, response.statusCode(), response.body());
    }

    private static Path tempDir() {
        try {
            return Files.createTempDirectory("mw-apollo-bootstrap-test-");
        } catch (java.io.IOException e) {
            throw new IllegalStateException(e);
        }
    }

    @Configuration
    static class BootstrapSampleApp {

        @Bean
        SampleRefreshable sampleRefreshable() {
            return new SampleRefreshable();
        }
    }

    /**
     * Mirrors the startup check made by third-party helpers such as ApolloRefreshableProperties:
     * fail if the namespace has no REMOTE/LOCAL source yet.
     */
    static class SampleRefreshable implements InitializingBean {
        private Config config;
        private final Map<String, String> properties = new HashMap<>();

        @Override
        public void afterPropertiesSet() {
            config = ConfigService.getConfig("application");
            if (config.getSourceType() == ConfigSourceType.NONE) {
                throw new IllegalStateException(
                        "ApolloRefreshableProperties | Unable to load properties from apollo, namespace 'application' not found");
            }
            Set<String> names = config.getPropertyNames();
            for (String name : names) {
                if (name.startsWith("prefix1.")) {
                    properties.put(name.substring("prefix1.".length()), config.getProperty(name, null));
                }
            }
        }

        String get(String key) {
            assertNotNull(properties.get(key), "missing property " + key);
            return properties.get(key);
        }
    }
}
