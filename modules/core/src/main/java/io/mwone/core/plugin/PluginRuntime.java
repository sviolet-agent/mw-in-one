package io.mwone.core.plugin;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Resolved ports of one plugin, available to the plugin after planning.
 */
public final class PluginRuntime {

    private final String pluginId;
    private final Map<String, ResolvedNode> nodes;

    PluginRuntime(String pluginId, List<ResolvedNode> nodes) {
        this.pluginId = pluginId;
        Map<String, ResolvedNode> map = new LinkedHashMap<>();
        for (ResolvedNode node : nodes) {
            map.put(node.key(), node);
        }
        // Preserve declaration order: presentations and addresses rely on node order.
        this.nodes = Collections.unmodifiableMap(new LinkedHashMap<>(map));
    }

    public String pluginId() {
        return pluginId;
    }

    public ResolvedNode node(String key) {
        ResolvedNode node = nodes.get(key);
        if (node == null) {
            throw new IllegalArgumentException(
                    "Plugin '" + pluginId + "' has no node '" + key + "'. Known nodes: " + nodes.keySet());
        }
        return node;
    }

    public int port(String key) {
        return node(key).port();
    }

    public List<ResolvedNode> nodes() {
        return List.copyOf(nodes.values());
    }
}
