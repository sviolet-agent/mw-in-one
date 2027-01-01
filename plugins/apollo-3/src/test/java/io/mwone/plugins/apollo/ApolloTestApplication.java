package io.mwone.plugins.apollo;

import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;

/**
 * Minimal Spring Boot application used by the plugin regression tests. It loads the core and
 * Apollo auto-configurations exactly like the real {@code app} module does.
 */
@SpringBootConfiguration
@EnableAutoConfiguration
public class ApolloTestApplication {
}