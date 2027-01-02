package io.mwone.plugins.rocketmq;

import io.mwone.core.config.SimProperties;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

/**
 * Registers the RocketMQ Remoting simulator plugin when it is packaged and enabled.
 */
@AutoConfiguration
@EnableConfigurationProperties(RocketmqProperties.class)
@ConditionalOnProperty(prefix = "sim.plugins.rocketmq-remoting", name = "enabled",
        havingValue = "true", matchIfMissing = true)
public class RocketmqAutoConfiguration {

    @Bean
    public RocketmqPlugin rocketmqPlugin(RocketmqProperties properties, SimProperties simProperties) {
        return new RocketmqPlugin(properties, simProperties);
    }

    @Bean
    public RocketmqAdminController rocketmqAdminController(RocketmqPlugin plugin) {
        return new RocketmqAdminController(plugin);
    }
}
