package io.mwone.plugins.eureka;

import io.mwone.core.autoconfigure.MwCoreAutoConfiguration;
import io.mwone.core.plugin.SimPlugin;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

/**
 * Registers the Eureka plugin when packaged into the application (disabled only when
 * {@code sim.plugins.eureka.enabled=false}).
 */
@AutoConfiguration(after = MwCoreAutoConfiguration.class)
@ConditionalOnProperty(prefix = "sim.plugins.eureka", name = "enabled", havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(EurekaProperties.class)
public class EurekaAutoConfiguration {

    @Bean
    public EurekaRegistry eurekaRegistry(EurekaProperties properties) {
        return new EurekaRegistry(properties);
    }

    @Bean
    public SimPlugin eurekaPlugin(EurekaRegistry registry, EurekaProperties properties) {
        return new EurekaPlugin(registry, properties);
    }

    @Bean
    public EurekaController eurekaController(EurekaRegistry registry) {
        return new EurekaController(registry);
    }

    @Bean
    public EurekaAdminController eurekaAdminController(EurekaRegistry registry) {
        return new EurekaAdminController(registry);
    }
}