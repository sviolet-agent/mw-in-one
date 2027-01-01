package io.mwone.plugins.xxljob;

import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;

/**
 * Minimal Spring Boot application used by the simulator regression tests. It loads the core
 * and XXL-JOB auto-configurations exactly like the real {@code app} module does.
 */
@SpringBootConfiguration
@EnableAutoConfiguration
public class XxlJobTestApplication {
}
