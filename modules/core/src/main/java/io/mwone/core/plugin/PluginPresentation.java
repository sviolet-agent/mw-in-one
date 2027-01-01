package io.mwone.core.plugin;

import java.util.List;

/**
 * Dynamic presentation of a plugin for the current visitor-facing host.
 *
 * @param modes active deployment modes (only modes that are actually listening)
 * @param pages optional management pages
 */
public record PluginPresentation(List<ModeView> modes, List<PageView> pages) {

    public PluginPresentation {
        modes = modes == null ? List.of() : List.copyOf(modes);
        pages = pages == null ? List.of() : List.copyOf(pages);
    }

    public PluginPresentation(List<ModeView> modes) {
        this(modes, List.of());
    }
}