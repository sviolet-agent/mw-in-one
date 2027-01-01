package io.mwone.plugins.redis;

import io.mwone.core.autoconfigure.MwCoreAutoConfiguration;
import io.mwone.core.config.SimProperties;
import io.mwone.core.plugin.SimPlugin;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

/**
 * Registers the Redis plugin when packaged into the application (disabled only when
 * {@code sim.plugins.redis-8.enabled=false}).
 */
@AutoConfiguration(after = MwCoreAutoConfiguration.class)
@ConditionalOnProperty(prefix = "sim.plugins.redis-8", name = "enabled", havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(RedisProperties.class)
public class RedisAutoConfiguration {

    @Bean
    public SimPlugin redisPlugin(RedisProperties properties, SimProperties simProperties) {
        return new RedisPlugin(properties, simProperties);
    }
}