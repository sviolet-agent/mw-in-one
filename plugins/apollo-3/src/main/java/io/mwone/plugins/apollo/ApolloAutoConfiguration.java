package io.mwone.plugins.apollo;

import io.mwone.core.autoconfigure.MwCoreAutoConfiguration;
import io.mwone.core.config.SimProperties;
import io.mwone.core.plugin.PluginRegistry;
import io.mwone.core.plugin.SimPlugin;
import java.nio.file.Path;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

/**
 * Registers the Apollo plugin when packaged into the application (disabled only when
 * {@code sim.plugins.apollo-3.enabled=false}).
 */
@AutoConfiguration(after = MwCoreAutoConfiguration.class)
@ConditionalOnProperty(prefix = "sim.plugins.apollo-3", name = "enabled", havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(ApolloProperties.class)
public class ApolloAutoConfiguration {

    @Bean
    public ApolloConfigStore apolloConfigStore(ApolloProperties properties) {
        String dataDir = properties.getDataDir();
        if (dataDir == null || dataDir.isBlank()) {
            return new ApolloConfigStore();
        }
        return new ApolloConfigStore(Path.of(dataDir.trim()));
    }

    @Bean
    public SimPlugin apolloPlugin(ApolloProperties properties) {
        return new ApolloPlugin(properties);
    }

    @Bean
    public ApolloConfigController apolloConfigController(ApolloConfigStore store) {
        return new ApolloConfigController(store);
    }

    @Bean
    public ApolloNotificationController apolloNotificationController(ApolloConfigStore store,
            ApolloProperties properties) {
        return new ApolloNotificationController(store, properties);
    }

    @Bean
    public ApolloServiceController apolloServiceController(PluginRegistry registry, SimProperties simProperties) {
        return new ApolloServiceController(registry, simProperties);
    }

    @Bean
    public ApolloAdminController apolloAdminController(ApolloConfigStore store) {
        return new ApolloAdminController(store);
    }
}
