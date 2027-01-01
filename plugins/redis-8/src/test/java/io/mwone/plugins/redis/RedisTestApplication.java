package io.mwone.plugins.redis;

import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;

/**
 * Minimal Spring Boot application used by the Redis plugin regression tests. It loads the core
 * and Redis auto-configurations exactly like the real {@code app} module does.
 */
@SpringBootConfiguration
@EnableAutoConfiguration
public class RedisTestApplication {
}