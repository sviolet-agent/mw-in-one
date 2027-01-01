package io.mwone.core.plugin;

import io.mwone.core.config.SimProperties;
import jakarta.annotation.PreDestroy;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.env.Environment;

/**
 * Collects every {@link SimPlugin} bean, resolves their port plans, preflights ports and
 * owns their lifecycle. One instance exists per application context.
 */
public class PluginRegistry {

    private static final Logger log = LoggerFactory.getLogger(PluginRegistry.class);

    private final Map<String, Entry> entries = new LinkedHashMap<>();
    private final List<ResolvedNode> httpNodes = new ArrayList<>();
    private final Map<Integer, ResolvedNode> httpNodeByPort = new HashMap<>();
    private boolean started;

    public PluginRegistry(List<SimPlugin> plugins, SimProperties properties, Environment environment) {
        List<SimPlugin> ordered = new ArrayList<>(plugins);
        ordered.sort(Comparator.comparingInt((SimPlugin plugin) -> plugin.descriptor().order())
                .thenComparing(plugin -> plugin.descriptor().id()));

        int offset = properties.getPortOffset();
        Map<Integer, String> claimed = new LinkedHashMap<>();
        int indexPort = resolveIndexPort(environment);
        if (indexPort > 0) {
            claimed.put(indexPort, "index (server.port)");
        }

        for (SimPlugin plugin : ordered) {
            PluginDescriptor descriptor = plugin.descriptor();
            if (entries.containsKey(descriptor.id())) {
                throw new IllegalStateException("Duplicate plugin id: " + descriptor.id());
            }
            PluginPlan plan = plugin.plan(new PlanRequest(offset));
            if (plan == null) {
                throw new IllegalStateException("Plugin '" + descriptor.id() + "' returned a null plan");
            }
            List<ResolvedNode> nodes = new ArrayList<>();
            Set<String> keys = new HashSet<>();
            for (NodePlan node : plan.nodes()) {
                long effective = (long) node.basePort() + offset;
                if (effective < 1 || effective > 65535) {
                    throw new IllegalStateException("Plugin '" + descriptor.id() + "' node '" + node.key()
                            + "' resolves to an invalid port: " + effective
                            + " (base " + node.basePort() + " + offset " + offset + ")");
                }
                if (!keys.add(node.key())) {
                    throw new IllegalStateException(
                            "Plugin '" + descriptor.id() + "' declares duplicate node key '" + node.key() + "'");
                }
                int port = (int) effective;
                String owner = descriptor.id() + "/" + node.key();
                String previous = claimed.putIfAbsent(port, owner);
                if (previous != null) {
                    throw new IllegalStateException("Port " + port + " is claimed by both '" + previous + "' and '"
                            + owner + "'. Adjust the port settings or sim.port-offset.");
                }
                nodes.add(new ResolvedNode(descriptor.id(), node.key(), node.role(), node.transport(), port,
                        node.description(), node.httpPathPrefixes()));
            }
            PluginRuntime runtime = new PluginRuntime(descriptor.id(), nodes);
            entries.put(descriptor.id(), new Entry(plugin, descriptor, runtime));
            for (ResolvedNode node : nodes) {
                if (node.transport() == Transport.HTTP) {
                    httpNodes.add(node);
                    httpNodeByPort.put(node.port(), node);
                }
            }
        }

        preflight(claimed);
        log.info("Planned {} plugin(s) on {} port(s): {}", entries.size(), claimed.size(), claimed);
    }

    private static int resolveIndexPort(Environment environment) {
        String value = environment.getProperty("server.port");
        if (value == null) {
            return 1234;
        }
        value = environment.resolvePlaceholders(value).trim();
        try {
            int port = Integer.parseInt(value);
            return port > 0 ? port : -1;
        } catch (NumberFormatException ignored) {
            return -1;
        }
    }

    private static void preflight(Map<Integer, String> claimed) {
        List<String> conflicts = new ArrayList<>();
        for (Map.Entry<Integer, String> entry : claimed.entrySet()) {
            int port = entry.getKey();
            try (ServerSocket socket = new ServerSocket()) {
                socket.setReuseAddress(false);
                socket.bind(new InetSocketAddress(port));
            } catch (IOException e) {
                conflicts.add(port + " (" + entry.getValue() + ")");
            }
        }
        if (!conflicts.isEmpty()) {
            throw new IllegalStateException("Cannot start mw-in-one, port(s) already in use: "
                    + String.join(", ", conflicts)
                    + ". Change the port in config/application.yml (server.port or sim.plugins.<id>.*) "
                    + "or disable a plugin, then retry.");
        }
    }

    public List<String> pluginIds() {
        return List.copyOf(entries.keySet());
    }

    public PluginDescriptor descriptor(String pluginId) {
        return entry(pluginId).descriptor;
    }

    public PluginRuntime runtime(String pluginId) {
        return entry(pluginId).runtime;
    }

    /** All resolved nodes, in plugin display order. */
    public List<ResolvedNode> nodes() {
        List<ResolvedNode> all = new ArrayList<>();
        for (Entry entry : entries.values()) {
            all.addAll(entry.runtime.nodes());
        }
        return all;
    }

    /** Nodes served by the shared embedded Tomcat via additional connectors. */
    public List<ResolvedNode> httpNodes() {
        return List.copyOf(httpNodes);
    }

    /** Owner of the HTTP connector bound to {@code localPort}, or null for the index connector. */
    public ResolvedNode httpNodeForPort(int localPort) {
        return httpNodeByPort.get(localPort);
    }

    public PluginPresentation present(String pluginId, String host) {
        Entry entry = entry(pluginId);
        PluginPresentation presentation = entry.plugin.present(new PresentationContext(host, entry.runtime));
        return presentation == null ? new PluginPresentation(List.of()) : presentation;
    }

    public synchronized void startAll() {
        if (started) {
            return;
        }
        List<Entry> startedEntries = new ArrayList<>();
        for (Entry entry : entries.values()) {
            try {
                log.debug("Starting plugin {}", entry.descriptor.id());
                entry.plugin.start(entry.runtime);
                startedEntries.add(entry);
            } catch (Exception e) {
                for (int i = startedEntries.size() - 1; i >= 0; i--) {
                    stopQuietly(startedEntries.get(i));
                }
                throw new IllegalStateException(
                        "Failed to start plugin '" + entry.descriptor.id() + "': " + e.getMessage(), e);
            }
        }
        started = true;
        log.info("Started {} plugin(s): {}", entries.size(), entries.keySet());
    }

    @PreDestroy
    public synchronized void stopAll() {
        if (!started) {
            return;
        }
        List<Entry> entriesToStop = new ArrayList<>(entries.values());
        for (int i = entriesToStop.size() - 1; i >= 0; i--) {
            stopQuietly(entriesToStop.get(i));
        }
        started = false;
        log.info("Stopped all plugins");
    }

    private void stopQuietly(Entry entry) {
        try {
            entry.plugin.stop();
        } catch (Exception e) {
            log.warn("Error while stopping plugin '{}': {}", entry.descriptor.id(), e.toString());
        }
    }

    private Entry entry(String pluginId) {
        Entry entry = entries.get(pluginId);
        if (entry == null) {
            throw new IllegalArgumentException("Plugin not found or disabled: '" + pluginId + "'. Available: "
                    + entries.keySet());
        }
        return entry;
    }

    private static final class Entry {

        private final SimPlugin plugin;
        private final PluginDescriptor descriptor;
        private final PluginRuntime runtime;

        private Entry(SimPlugin plugin, PluginDescriptor descriptor, PluginRuntime runtime) {
            this.plugin = plugin;
            this.descriptor = descriptor;
            this.runtime = runtime;
        }
    }

    /** Resolved node of a plugin, for callers that only have descriptors. */
    public Collection<ResolvedNode> nodesOf(String pluginId) {
        return entry(pluginId).runtime.nodes();
    }
}