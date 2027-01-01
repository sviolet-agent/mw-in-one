package io.mwone.core.plugin;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * Immutable plan returned by {@link SimPlugin#plan(PlanRequest)}.
 */
public final class PluginPlan {

    private final List<NodePlan> nodes;

    private PluginPlan(List<NodePlan> nodes) {
        this.nodes = List.copyOf(nodes);
    }

    public List<NodePlan> nodes() {
        return nodes;
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {

        private final List<NodePlan> nodes = new ArrayList<>();

        private Builder() {
        }

        /**
         * Declares an HTTP node served by the shared embedded Tomcat.
         */
        public Builder http(String key, String role, int basePort, String description, String... pathPrefixes) {
            this.nodes.add(new NodePlan(key, role, Transport.HTTP, basePort, description,
                    pathPrefixes == null ? Set.of() : Set.of(pathPrefixes)));
            return this;
        }

        /**
         * Declares a raw TCP node. The plugin starts/stops its own listener in
         * {@link SimPlugin#start(PluginRuntime)} / {@link SimPlugin#stop()}.
         */
        public Builder tcp(String key, String role, int basePort, String description) {
            this.nodes.add(new NodePlan(key, role, Transport.TCP, basePort, description, Set.of()));
            return this;
        }

        public PluginPlan build() {
            if (nodes.isEmpty()) {
                throw new IllegalStateException("A plugin must declare at least one node");
            }
            return new PluginPlan(nodes);
        }
    }
}