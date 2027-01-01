package io.mwone.core.autoconfigure;

import io.mwone.core.config.SimProperties;
import io.mwone.core.plugin.PluginRegistry;
import io.mwone.core.plugin.ResolvedNode;
import io.mwone.core.plugin.SimPlugin;
import io.mwone.core.web.IndexApiController;
import io.mwone.core.web.InfoService;
import io.mwone.core.web.PortAccessFilter;
import java.util.List;
import org.apache.catalina.connector.Connector;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.tomcat.TomcatWebServerFactory;
import org.springframework.boot.web.server.WebServerFactoryCustomizer;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.boot.web.server.servlet.ConfigurableServletWebServerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.core.Ordered;
import org.springframework.core.env.Environment;

/**
 * Core platform auto-configuration. Contributes the plugin registry, the additional
 * Tomcat connectors used by HTTP middleware plugins, port isolation and the index APIs.
 */
@AutoConfiguration
@ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
@EnableConfigurationProperties(SimProperties.class)
public class MwCoreAutoConfiguration {

    public static final int INDEX_MAX_THREADS = 32;
    public static final int PLUGIN_MAX_THREADS = 32;

    @Bean
    public PluginRegistry mwPluginRegistry(List<SimPlugin> plugins, SimProperties properties, Environment environment) {
        return new PluginRegistry(plugins, properties, environment);
    }

    @Bean
    public ApplicationRunner mwPluginStarter(PluginRegistry registry) {
        return args -> registry.startAll();
    }

    @Bean
    public WebServerFactoryCustomizer<ConfigurableServletWebServerFactory> mwExtraConnectorCustomizer(
            PluginRegistry registry) {
        return factory -> {
            if (!(factory instanceof TomcatWebServerFactory tomcat)) {
                throw new IllegalStateException(
                        "mw-in-one requires the embedded Tomcat web server (the default of spring-boot-starter-webmvc)");
            }
            for (ResolvedNode node : registry.httpNodes()) {
                Connector connector = new Connector("org.apache.coyote.http11.Http11NioProtocol");
                connector.setPort(node.port());
                connector.setScheme("http");
                connector.setSecure(false);
                connector.setProperty("maxThreads", String.valueOf(PLUGIN_MAX_THREADS));
                connector.setProperty("minSpareThreads", "2");
                connector.setProperty("maxConnections", "1000");
                tomcat.addAdditionalConnectors(connector);
            }
        };
    }

    @Bean
    public FilterRegistrationBean<PortAccessFilter> mwPortAccessFilter(PluginRegistry registry) {
        FilterRegistrationBean<PortAccessFilter> registration = new FilterRegistrationBean<>(new PortAccessFilter(registry));
        registration.setName("mwPortAccessFilter");
        registration.addUrlPatterns("/*");
        registration.setOrder(Ordered.HIGHEST_PRECEDENCE + 10);
        return registration;
    }

    @Bean
    public InfoService mwInfoService(PluginRegistry registry, SimProperties properties) {
        return new InfoService(registry, properties);
    }

    @Bean
    public IndexApiController mwIndexApiController(InfoService infoService, SimProperties properties) {
        return new IndexApiController(infoService, properties);
    }
}