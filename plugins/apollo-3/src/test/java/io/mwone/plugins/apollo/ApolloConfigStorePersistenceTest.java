package io.mwone.plugins.apollo;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * File persistence of published Apollo configs under {@code <data-dir>/configs.json}.
 */
class ApolloConfigStorePersistenceTest {

    @TempDir
    Path dataDir;

    @Test
    void publishedConfigsSurviveRestartAndKeepReleaseMetadata() throws Exception {
        ApolloConfigStore first = new ApolloConfigStore(dataDir);
        String content = "greeting=你好\\nquoted=\"value\"\nlist=1,2,3\n";
        ApolloConfigStore.StoredConfig published = first.publish("demo-app", "default", "application", content);
        ApolloConfigStore.StoredConfig yaml = first.publish("demo-app", "dev", "feature.yaml", "feature:\n  on: true\n");

        Path file = dataDir.resolve("configs.json");
        assertTrue(Files.exists(file), "configs.json should be created under data-dir");
        assertTrue(Files.readString(file).contains("demo-app"));

        ApolloConfigStore second = new ApolloConfigStore(dataDir);
        assertEquals(2, second.list().size());
        ApolloConfigStore.StoredConfig loaded = second.findForClient("demo-app", "default", "application");
        assertNotNull(loaded);
        assertEquals(content, loaded.content());
        assertEquals(published.releaseKey(), loaded.releaseKey());
        assertEquals(published.releaseId(), loaded.releaseId());
        assertEquals(published.updatedAt(), loaded.updatedAt());
        assertEquals(ConfigFormat.PROPERTIES, loaded.format());
        assertEquals(yaml.content(), second.findExact("demo-app", "dev", "feature.yaml").content());
        assertEquals(ConfigFormat.YAML, second.findExact("demo-app", "dev", "feature.yaml").format());

        // The sequence continues after reload so new publishes keep increasing release ids.
        ApolloConfigStore.StoredConfig updated = second.publish("demo-app", "default", "application",
                "greeting=updated\n");
        assertEquals(yaml.releaseId() + 1, updated.releaseId());
        ApolloConfigStore third = new ApolloConfigStore(dataDir);
        assertEquals("greeting=updated\n",
                third.findForClient("demo-app", "default", "application").content());
        assertEquals(updated.releaseKey(),
                third.findForClient("demo-app", "default", "application").releaseKey());
    }

    @Test
    void nullDataDirKeepsMemoryOnlyBehaviour() {
        ApolloConfigStore memory = new ApolloConfigStore();
        ApolloConfigStore.StoredConfig published = memory.publish("app", "default", "application", "k=v");
        assertEquals("k=v", memory.findForClient("app", "default", "application").content());
        assertEquals(published.releaseId(), memory.list().get(0).releaseId());
    }
}
