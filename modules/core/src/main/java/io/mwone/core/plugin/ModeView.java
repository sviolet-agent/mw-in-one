package io.mwone.core.plugin;

import java.util.List;

/**
 * One deployment shape of a plugin, e.g. Redis "standalone", "sentinel" or "cluster".
 *
 * @param id stable mode id
 * @param name display name
 * @param summary short explanation (including "shared in-memory state" caveats)
 * @param endpoints copyable addresses
 * @param snippets framework configuration fragments
 */
public record ModeView(
        String id,
        String name,
        String summary,
        List<EndpointView> endpoints,
        List<SnippetView> snippets) {

    public ModeView {
        endpoints = endpoints == null ? List.of() : List.copyOf(endpoints);
        snippets = snippets == null ? List.of() : List.copyOf(snippets);
    }
}