package io.mwone.plugins.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

/**
 * Locks the default Redis deployment shape to sentinel so an empty config keeps the
 * multi-port sentinel topology.
 */
class RedisPropertiesTest {

    @Test
    void defaultModeIsSentinel() {
        RedisProperties properties = new RedisProperties();
        assertEquals("sentinel", properties.getMode());
        assertEquals(RedisMode.SENTINEL, RedisMode.parse(properties.getMode()));
    }
}