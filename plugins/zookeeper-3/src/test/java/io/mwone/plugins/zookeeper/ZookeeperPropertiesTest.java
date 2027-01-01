package io.mwone.plugins.zookeeper;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Locks the default ZooKeeper ensemble facade to three ports.
 */
class ZookeeperPropertiesTest {

    @Test
    void defaultPortsAreThree() {
        assertEquals(List.of(2181, 2182, 2183), new ZookeeperProperties().getPorts());
    }
}