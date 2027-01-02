package io.mwone.core.plugin;

import java.util.List;

/**
 * Dynamic presentation of a plugin for the current visitor-facing host.
 *
 * @param modes active deployment modes (only modes that are actually listening)
 * @param pages optional management pages (HTML for humans)
 * @param managementApis AI/CLI JSON management APIs on the index port
 * @param curlExamples copy-pasteable end-to-end examples for management APIs
 * @param managementNotes extra notes about formats, notifications, enums and limitations
 */
public record PluginPresentation(
        List<ModeView> modes,
        List<PageView> pages,
        List<ManagementApiView> managementApis,
        List<CurlExampleView> curlExamples,
        List<String> managementNotes) {

    public PluginPresentation {
        modes = modes == null ? List.of() : List.copyOf(modes);
        pages = pages == null ? List.of() : List.copyOf(pages);
        managementApis = managementApis == null ? List.of() : List.copyOf(managementApis);
        curlExamples = curlExamples == null ? List.of() : List.copyOf(curlExamples);
        managementNotes = managementNotes == null ? List.of() : List.copyOf(managementNotes);
    }

    public PluginPresentation(List<ModeView> modes, List<PageView> pages) {
        this(modes, pages, List.of(), List.of(), List.of());
    }

    public PluginPresentation(List<ModeView> modes) {
        this(modes, List.of());
    }
}