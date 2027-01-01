package io.mwone.core.plugin;

import java.util.Objects;
import java.util.Set;

/**
 * Declaration of one virtual node a plugin wants to listen on. The port is a base port;
 * the core applies {@code sim.port-offset} before binding.
 *
 * @param key unique node key inside its plugin, e.g. {@code config-1}, {@code redis-master}
 * @param role human readable role, e.g. {@code config-service}, {@code sentinel}
 * @param transport how the node is served
 * @param basePort default/base port, before the global offset
 * @param description short node description for the index page
 * @param httpPathPrefixes for HTTP nodes: URI prefixes that are allowed on this port
 */
public record NodePlan(
        String key,
        String role,
        Transport transport,
        int basePort,
        String description,
        Set<String> httpPathPrefixes) {

    public NodePlan {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(role, "role");
        Objects.requireNonNull(transport, "transport");
        if (key.isBlank() || role.isBlank()) {
            throw new IllegalArgumentException("Node key and role must not be blank");
        }
        if (basePort < 1 || basePort > 65535) {
            throw new IllegalArgumentException("Node '" + key + "' has invalid base port: " + basePort);
        }
        description = description == null ? "" : description;
        httpPathPrefixes = httpPathPrefixes == null ? Set.of() : Set.copyOf(httpPathPrefixes);
        if (transport == Transport.HTTP && httpPathPrefixes.isEmpty()) {
            throw new IllegalArgumentException("HTTP node '" + key + "' must declare at least one path prefix");
        }
        for (String prefix : httpPathPrefixes) {
            if (prefix == null || !prefix.startsWith("/")) {
                throw new IllegalArgumentException("HTTP path prefix must start with '/': " + prefix);
            }
        }
    }
}