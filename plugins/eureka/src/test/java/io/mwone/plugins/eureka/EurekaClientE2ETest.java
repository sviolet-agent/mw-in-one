package io.mwone.plugins.eureka;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.netflix.discovery.EurekaClient;
import com.netflix.discovery.shared.Application;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * End-to-end regression with the official Spring Cloud Netflix Eureka client
 * (spring-cloud-starter-netflix-eureka-client 5.1.1 / eureka-client 2.0.6): registration,
 * registry fetch, delta-based discovery of a second instance, and deregistration on shutdown.
 */
@SpringBootTest(classes = EurekaTestApplication.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class EurekaClientE2ETest {

    private static final int SERVER_PORT_1;
    private static final int SERVER_PORT_2;

    static {
        int[] ports = TestPorts.allocate(2);
        SERVER_PORT_1 = ports[0];
        SERVER_PORT_2 = ports[1];
    }

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("server.port", () -> "0");
        registry.add("sim.plugins.eureka.ports", () -> SERVER_PORT_1 + "," + SERVER_PORT_2);
        registry.add("sim.plugins.eureka.eviction-interval-ms", () -> "1000");
    }

    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void officialClientRegistersFetchesRegistryAndDeregistersOnShutdown() throws Exception {
        ConfigurableApplicationContext clientContext = new SpringApplicationBuilder(EurekaClientTestApplication.class)
                .web(WebApplicationType.SERVLET)
                .properties(
                        "server.port=0",
                        "spring.application.name=eureka-client-sample",
                        "eureka.client.serviceUrl.defaultZone=http://127.0.0.1:" + SERVER_PORT_1
                                + "/eureka/,http://127.0.0.1:" + SERVER_PORT_2 + "/eureka/",
                        "eureka.client.fetch-registry=true",
                        "eureka.client.register-with-eureka=true",
                        "eureka.client.registry-fetch-interval-seconds=1",
                        "eureka.client.instance-info-replication-interval-seconds=1",
                        "eureka.instance.lease-renewal-interval-in-seconds=1",
                        "eureka.instance.lease-expiration-duration-in-seconds=3",
                        "eureka.instance.instance-id=client-sample-1",
                        "eureka.instance.prefer-ip-address=true",
                        "eureka.instance.ip-address=127.0.0.1",
                        "eureka.instance.hostname=localhost",
                        "logging.level.root=WARN")
                .run();
        try {
            // 1. The client registers with one of the two service URLs; the shared registry sees it.
            await("Eureka client registration", 20_000L, () -> {
                try {
                    JsonNode apps = mapper.readTree(get("/eureka/apps/EUREKA-CLIENT-SAMPLE").body());
                    return findInstance(apps.get("application"), "client-sample-1") != null;
                } catch (Exception e) {
                    return false;
                }
            });
            JsonNode registered = findInstance(
                    mapper.readTree(get("/eureka/apps/EUREKA-CLIENT-SAMPLE").body()).get("application"), "client-sample-1");
            assertNotNull(registered);
            assertEquals("EUREKA-CLIENT-SAMPLE", registered.get("app").asString());
            assertEquals("UP", registered.get("status").asString());
            assertEquals("127.0.0.1", registered.get("ipAddr").asString());
            assertEquals("client-sample-1", registered.get("instanceId").asString());
            assertTrue(registered.get("port").get("$").asInt() > 0);

            // The other Eureka port serves the same registry
            JsonNode viaSecondPort = mapper.readTree(get("/eureka/apps/EUREKA-CLIENT-SAMPLE", SERVER_PORT_2).body());
            assertNotNull(findInstance(viaSecondPort.get("application"), "client-sample-1"));

            // 2. Register a second service instance directly through the REST API.
            HttpResponse<String> second = post("/eureka/apps/BFF-SERVICE", secondInstanceJson());
            assertEquals(204, second.statusCode());

            // 3. The official client discovers both applications from its periodic registry fetch
            //    (full fetch first, then delta pulls against the same registry).
            EurekaClient eurekaClient = clientContext.getBean(EurekaClient.class);
            await("Eureka client discovers EUREKA-CLIENT-SAMPLE", 20_000L,
                    () -> eurekaClient.getApplication("EUREKA-CLIENT-SAMPLE") != null);
            Application own = eurekaClient.getApplication("EUREKA-CLIENT-SAMPLE");
            assertEquals(1, own.getInstances().size());
            assertEquals("client-sample-1", own.getInstances().get(0).getId());

            await("Eureka client discovers BFF-SERVICE via delta fetch", 20_000L,
                    () -> eurekaClient.getApplication("BFF-SERVICE") != null);
            Application bff = eurekaClient.getApplication("BFF-SERVICE");
            assertEquals(1, bff.getInstances().size());
            assertEquals("bff-1", bff.getInstances().get(0).getId());
            assertEquals("UP", bff.getInstances().get(0).getStatus().name());

            // 4. Closing the client context shuts the DiscoveryClient down and cancels its lease.
            clientContext.close();
            clientContext = null;
            await("Eureka client deregistration", 20_000L,
                    () -> {
                        try {
                            return get("/eureka/apps/EUREKA-CLIENT-SAMPLE").statusCode() == 404;
                        } catch (Exception e) {
                            return false;
                        }
                    });
        } finally {
            if (clientContext != null) {
                clientContext.close();
            }
        }
    }

    private String secondInstanceJson() {
        long now = System.currentTimeMillis();
        return "{\"instance\":{"
                + "\"instanceId\":\"bff-1\",\"hostName\":\"localhost\",\"app\":\"BFF-SERVICE\",\"ipAddr\":\"127.0.0.1\","
                + "\"status\":\"UP\",\"overriddenStatus\":\"UNKNOWN\","
                + "\"port\":{\"$\":19090,\"@enabled\":\"true\"},\"securePort\":{\"$\":443,\"@enabled\":\"false\"},"
                + "\"countryId\":1,"
                + "\"dataCenterInfo\":{\"@class\":\"com.netflix.appinfo.InstanceInfo$DefaultDataCenterInfo\",\"name\":\"MyOwn\"},"
                + "\"leaseInfo\":{\"renewalIntervalInSecs\":30,\"durationInSecs\":90,\"registrationTimestamp\":0,"
                + "\"lastRenewalTimestamp\":0,\"evictionTimestamp\":0,\"serviceUpTimestamp\":0},"
                + "\"metadata\":{\"zone\":\"z2\"},"
                + "\"vipAddress\":\"BFF-SERVICE\",\"secureVipAddress\":\"BFF-SERVICE\","
                + "\"isCoordinatingDiscoveryServer\":\"false\","
                + "\"lastUpdatedTimestamp\":\"" + now + "\",\"lastDirtyTimestamp\":\"" + now + "\"}}";
    }

    private static JsonNode findInstance(JsonNode application, String instanceId) {
        if (application == null) {
            return null;
        }
        for (JsonNode instance : application.get("instance")) {
            if (instanceId.equals(instance.get("instanceId").asString())) {
                return instance;
            }
        }
        return null;
    }

    private HttpResponse<String> get(String path) throws Exception {
        return get(path, SERVER_PORT_1);
    }

    private HttpResponse<String> get(String path, int port) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
                .timeout(Duration.ofSeconds(5)).header("Accept", "application/json").GET().build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> post(String path, String json) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + SERVER_PORT_2 + path))
                .timeout(Duration.ofSeconds(5))
                .header("Content-Type", "application/json")
                .header("Accept", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(json, StandardCharsets.UTF_8)).build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private static void await(String description, long timeoutMs, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(150);
        }
        throw new AssertionError("Timed out waiting for: " + description);
    }
}
