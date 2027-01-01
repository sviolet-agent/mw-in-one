package io.mwone.core.plugin;

import java.util.Set;

/**
 * A node plan after the core applied the global port offset.
 */
public record ResolvedNode(
        String pluginId,
        String key,
        String role,
        Transport transport,
        int port,
        String description,
        Set<String> httpPathPrefixes) {
}