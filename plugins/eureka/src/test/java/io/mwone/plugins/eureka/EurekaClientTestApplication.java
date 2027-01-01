package io.mwone.plugins.eureka;

import io.mwone.core.autoconfigure.MwCoreAutoConfiguration;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;

/**
 * Spring Boot application used as the official Eureka client inside regression tests.
 * The simulator's own auto-configurations are excluded so this context only acts as a client.
 */
@SpringBootConfiguration
@EnableAutoConfiguration(exclude = {MwCoreAutoConfiguration.class, EurekaAutoConfiguration.class})
public class EurekaClientTestApplication {
}