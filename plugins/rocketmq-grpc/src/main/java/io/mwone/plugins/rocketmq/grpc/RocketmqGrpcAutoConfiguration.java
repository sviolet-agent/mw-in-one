package io.mwone.plugins.rocketmq.grpc;

import io.mwone.core.autoconfigure.MwCoreAutoConfiguration;
import io.mwone.core.config.SimProperties;
import io.mwone.core.plugin.SimPlugin;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

/**
 * Registers the RocketMQ gRPC simulator when packaged into the application (enabled unless
 * {@code sim.plugins.rocketmq-grpc.enabled=false}).
 */
@AutoConfiguration(after = MwCoreAutoConfiguration.class)
@ConditionalOnProperty(prefix = "sim.plugins.rocketmq-grpc", name = "enabled", havingValue = "true",
        matchIfMissing = true)
@EnableConfigurationProperties(RocketmqGrpcProperties.class)
public class RocketmqGrpcAutoConfiguration {

    @Bean
    public SimPlugin rocketmqGrpcPlugin(RocketmqGrpcProperties properties, SimProperties simProperties) {
        return new RocketmqGrpcPlugin(properties, simProperties);
    }
}