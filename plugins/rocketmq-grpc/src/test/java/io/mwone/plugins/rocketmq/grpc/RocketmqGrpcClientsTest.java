package io.mwone.plugins.rocketmq.grpc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.env.Environment;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/**
 * End-to-end regression with the official RocketMQ Java gRPC client
 * ({@code org.apache.rocketmq:rocketmq-client-java:5.2.1}).
 *
 * <p>The client jar is a fat shaded jar that bundles {@code apache.rocketmq.v2} protocol
 * classes generated against shaded gRPC/protobuf. The simulator server uses the unshaded
 * {@code rocketmq-proto:2.1.2}. To avoid those same-named classes colliding, the official
 * client runs in a dedicated child JVM while the Spring Boot server runs in the test JVM.
 */
@SpringBootTest(classes = RocketmqGrpcTestApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class RocketmqGrpcClientsTest {

    private static final int GRPC_PORT = TestPorts.allocate();

    @Autowired
    private Environment environment;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("server.port", () -> "0");
        registry.add("sim.plugins.rocketmq-grpc.port", () -> String.valueOf(GRPC_PORT));
        registry.add("sim.plugins.rocketmq-grpc.queue-nums", () -> "2");
        registry.add("sim.plugins.rocketmq-grpc.long-poll-timeout-ms", () -> "1000");
        registry.add("sim.plugins.rocketmq-grpc.receive-batch-size", () -> "8");
        registry.add("sim.plugins.rocketmq-grpc.invisible-duration-ms", () -> "60000");
    }

    @Test
    void producerAndPushConsumerExchangeMessages() throws Exception {
        runOfficialClient("producer-push", "mw-grpc-push-" + UUID.randomUUID(),
                "mw-grpc-push-group-" + UUID.randomUUID());
    }

    @Test
    void producerAndSimpleConsumerReceiveAckAndChangeInvisible() throws Exception {
        runOfficialClient("simple", "mw-grpc-simple-" + UUID.randomUUID(),
                "mw-grpc-simple-group-" + UUID.randomUUID());
    }

    @Test
    void delayedMessageIsInvisibleUntilDeliveryTimestamp() throws Exception {
        runOfficialClient("delay", "mw-grpc-delay-" + UUID.randomUUID(),
                "mw-grpc-delay-group-" + UUID.randomUUID());
    }

    @Test
    void unsupportedMessageTypesReturnExplicitProtocolErrors() throws Exception {
        runOfficialClient("unsupported-types", "mw-grpc-unsupported-" + UUID.randomUUID(),
                "mw-grpc-unsupported-group-" + UUID.randomUUID());
    }

    @Test
    void presentationListsGrpcEndpointAndLimitations() throws Exception {
        int indexPort = Integer.parseInt(environment.getProperty("local.server.port"));
        java.net.http.HttpClient http = java.net.http.HttpClient.newHttpClient();
        java.net.http.HttpResponse<String> llms = http.send(java.net.http.HttpRequest.newBuilder(
                        java.net.URI.create("http://127.0.0.1:" + indexPort + "/llms.txt")).GET().build(),
                java.net.http.HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        assertEquals(200, llms.statusCode());
        String body = llms.body();
        assertTrue(body.contains("rocketmq-grpc"));
        assertTrue(body.contains("127.0.0.1:" + GRPC_PORT));
        assertTrue(body.contains("SQL92/ClassFilter filtering"));
        assertTrue(body.contains("Not supported:"));
    }

    private void runOfficialClient(String mode, String topic, String group) throws Exception {
        String clientJar = System.getProperty("mw.rocketmq.grpc.clientJar");
        assertNotNull(clientJar, "mw.rocketmq.grpc.clientJar system property must be set by the build");
        assertTrue(Files.isRegularFile(Path.of(clientJar)), "official client jar does not exist: " + clientJar);
        Path testClasses = Path.of(RocketmqGrpcClientRunner.class.getProtectionDomain()
                .getCodeSource().getLocation().toURI());
        Path java = Path.of(System.getProperty("java.home"), "bin",
                System.getProperty("os.name", "").toLowerCase().contains("win") ? "java.exe" : "java");
        List<String> command = new ArrayList<>();
        command.add(java.toString());
        command.add("-Drocketmq.client.logRoot=" + Path.of(System.getProperty("java.io.tmpdir"), "rocketmq-grpc-client-logs"));
        command.add("-cp");
        command.add(clientJar + File.pathSeparator + testClasses);
        command.add(RocketmqGrpcClientRunner.class.getName());
        command.add(mode);
        command.add("127.0.0.1:" + GRPC_PORT);
        command.add(topic);
        command.add(group);

        Path outputFile = Files.createTempFile("mw-grpc-client-", ".log");
        Process process = new ProcessBuilder(command)
                .redirectErrorStream(true)
                .redirectOutput(outputFile.toFile())
                .start();
        boolean finished = process.waitFor(75, TimeUnit.SECONDS);
        if (!finished) {
            process.destroyForcibly();
            process.waitFor(5, TimeUnit.SECONDS);
        }
        String output = Files.readString(outputFile, StandardCharsets.UTF_8);
        if (!finished) {
            throw new AssertionError("official gRPC client runner timed out:\n" + output);
        }
        assertEquals(0, process.exitValue(), "official gRPC client runner failed:\n" + output);
        assertTrue(output.contains("RUNNER_OK"), "runner did not report success:\n" + output);
    }
}
