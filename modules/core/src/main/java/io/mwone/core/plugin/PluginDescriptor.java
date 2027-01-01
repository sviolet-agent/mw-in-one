package io.mwone.core.plugin;

import java.util.List;
import java.util.Objects;

/**
 * Static description of a plugin. Rendered on the index page and in the AI manifest.
 *
 * @param id stable plugin id, also used as configuration prefix: {@code sim.plugins.<id>.*}
 * @param name display name
 * @param version module / verified-server line, e.g. {@code Apollo 3.1.0 (client 2.x)}
 * @param summary one or two sentences
 * @param supported short list of supported capabilities
 * @param unsupported short list of explicitly unsupported capabilities
 * @param limitations caveats users must know (memory-only, no failover, ...)
 * @param order display order on the index page (lower first)
 */
public record PluginDescriptor(
        String id,
        String name,
        String version,
        String summary,
        List<String> supported,
        List<String> unsupported,
        List<String> limitations,
        int order) {

    public PluginDescriptor {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(version, "version");
        Objects.requireNonNull(summary, "summary");
        if (!id.matches("[a-z0-9][a-z0-9-]*")) {
            throw new IllegalArgumentException("Plugin id must match [a-z0-9][a-z0-9-]*: " + id);
        }
        supported = supported == null ? List.of() : List.copyOf(supported);
        unsupported = unsupported == null ? List.of() : List.copyOf(unsupported);
        limitations = limitations == null ? List.of() : List.copyOf(limitations);
    }
}