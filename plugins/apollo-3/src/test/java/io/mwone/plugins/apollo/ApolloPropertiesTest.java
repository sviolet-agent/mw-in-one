package io.mwone.plugins.apollo;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

/**
 * Locks the default Apollo persistence directory.
 */
class ApolloPropertiesTest {

    @Test
    void defaultDataDirIsLocalDataApollo() {
        assertEquals("data/apollo", new ApolloProperties().getDataDir());
    }
}