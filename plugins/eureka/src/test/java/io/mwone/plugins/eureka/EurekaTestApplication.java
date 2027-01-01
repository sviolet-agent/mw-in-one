package io.mwone.plugins.eureka;

import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;

/**
 * Minimal Spring Boot application used by the simulator regression tests. It loads the core
 * and Eureka auto-configurations exactly like the real {@code app} module does.
 */
@SpringBootConfiguration
@EnableAutoConfiguration
public class EurekaTestApplication {
}