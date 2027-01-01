package io.mwone.plugins.xxljob;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import tools.jackson.databind.ObjectMapper;

/**
 * Empty {@code access-token} disables the admin-side header check (official admin behavior).
 */
@SpringBootTest(classes = XxlJobTestApplication.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class XxlJobTokenDisabledTest {

    private static final int ADMIN_PORT;

    static {
        ADMIN_PORT = TestPorts.allocate(1)[0];
    }

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("server.port", () -> "0");
        registry.add("sim.plugins.xxl-job-3.port", () -> String.valueOf(ADMIN_PORT));
        registry.add("sim.plugins.xxl-job-3.access-token", () -> "");
    }

    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void blankAccessTokenDisablesValidationOnRegistryRemoveAndCallback() throws Exception {
        String app = "open-" + Long.toString(System.nanoTime(), 36);
        String body = "{\"registryGroup\":\"EXECUTOR\",\"registryKey\":\"" + app
                + "\",\"registryValue\":\"http://127.0.0.1:19997/\"}";

        // No token header at all
        HttpResponse<String> registered = post("/api/registry", null, body);
        assertEquals(200, registered.statusCode());
        assertEquals(200, codeOf(registered));
        // An arbitrary token header is also accepted when the configured token is blank
        HttpResponse<String> registeredWithToken = post("/api/registry", "anything", body);
        assertEquals(200, codeOf(registeredWithToken));
        assertEquals(200, codeOf(post("/api/registryRemove", null, body)));

        HttpResponse<String> callback = post("/api/callback", null,
                "[{\"logId\":1,\"logDateTim\":1,\"handleCode\":200,\"handleMsg\":\"x\"}]");
        assertEquals(200, callback.statusCode());
        assertEquals(200, codeOf(callback));
    }

    private int codeOf(HttpResponse<String> response) throws Exception {
        return mapper.readTree(response.body()).get("code").asInt();
    }

    private HttpResponse<String> post(String path, String token, String body) throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder(
                        URI.create("http://127.0.0.1:" + ADMIN_PORT + path))
                .timeout(Duration.ofSeconds(5))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8));
        if (token != null) {
            builder.header("XXL-JOB-ACCESS-TOKEN", token);
        }
        return http.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }
}
