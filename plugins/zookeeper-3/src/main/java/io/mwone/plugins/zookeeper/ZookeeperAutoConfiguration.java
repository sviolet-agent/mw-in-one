package io.mwone.plugins.zookeeper;

import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

/**
 * Registers the ZooKeeper simulator plugin when it is packaged and enabled.
 */
@AutoConfiguration
@EnableConfigurationProperties(ZookeeperProperties.class)
@ConditionalOnProperty(prefix = "sim.plugins.zookeeper-3", name = "enabled",
        havingValue = "true", matchIfMissing = true)
public class ZookeeperAutoConfiguration {

    @Bean
    public ZookeeperPlugin zookeeperPlugin(ZookeeperProperties properties) {
        return new ZookeeperPlugin(properties);
    }

    @Bean
    public ZookeeperAdminController zookeeperAdminController(ZookeeperPlugin plugin) {
        return new ZookeeperAdminController(plugin);
    }
}
