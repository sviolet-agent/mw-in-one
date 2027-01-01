package io.mwone.plugins.xxljob;

import io.mwone.core.autoconfigure.MwCoreAutoConfiguration;
import io.mwone.core.config.SimProperties;
import io.mwone.core.plugin.SimPlugin;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

/**
 * Registers the XXL-JOB admin simulator when packaged into the application (disabled only
 * when {@code sim.plugins.xxl-job-3.enabled=false}).
 */
@AutoConfiguration(after = MwCoreAutoConfiguration.class)
@ConditionalOnProperty(prefix = "sim.plugins.xxl-job-3", name = "enabled", havingValue = "true",
        matchIfMissing = true)
@EnableConfigurationProperties(XxlJobProperties.class)
public class XxlJobAutoConfiguration {

    @Bean
    public XxlJobRegistry xxlJobRegistry(XxlJobProperties properties) {
        return new XxlJobRegistry(properties);
    }

    @Bean
    public XxlJobRecordStore xxlJobRecordStore(XxlJobProperties properties) {
        return new XxlJobRecordStore(properties);
    }

    @Bean
    public XxlJobTriggerService xxlJobTriggerService(XxlJobRegistry registry, XxlJobRecordStore store,
            XxlJobProperties properties) {
        return new XxlJobTriggerService(registry, store, properties);
    }

    @Bean
    public SimPlugin xxlJobPlugin(XxlJobRegistry registry, XxlJobProperties properties) {
        return new XxlJobPlugin(registry, properties);
    }

    @Bean
    public XxlJobOpenApiController xxlJobOpenApiController(XxlJobRegistry registry, XxlJobRecordStore store,
            XxlJobProperties properties, SimProperties simProperties) {
        return new XxlJobOpenApiController(registry, store, properties, simProperties);
    }

    @Bean
    public XxlJobAdminController xxlJobAdminController(XxlJobRegistry registry, XxlJobRecordStore store,
            XxlJobTriggerService triggerService) {
        return new XxlJobAdminController(registry, store, triggerService);
    }
}
