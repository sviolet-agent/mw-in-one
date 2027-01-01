package io.mwone.plugins.eureka;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Locks the default Eureka multi-port facade to two ports.
 */
class EurekaPropertiesTest {

    @Test
    void defaultPortsAreTwo() {
        assertEquals(List.of(8761, 8762), new EurekaProperties().getPorts());
    }
}