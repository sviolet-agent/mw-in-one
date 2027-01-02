package io.mwone.core.plugin;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Dynamic presentation of a plugin for the current visitor-facing host.
 *
 * @param modes active deployment modes (only modes that are actually listening)
 * @param pages optional management pages (HTML for humans)
 * @param managementApis AI/CLI JSON management APIs on the index port
 * @param curlExamples copy-pasteable end-to-end examples for management APIs
 * @param managementNotes extra notes about formats, notifications, enums and limitations
 * @param schemas reusable JSON Schema components keyed by component name; referenced from
 *                operation schemas as {@code #/components/schemas/<name>}
 */
public record PluginPresentation(
        List<ModeView> modes,
        List<PageView> pages,
        List<ManagementApiView> managementApis,
        List<CurlExampleView> curlExamples,
        List<String> managementNotes,
        Map<String, Map<String, Object>> schemas) {

    public PluginPresentation {
        modes = modes == null ? List.of() : List.copyOf(modes);
        pages = pages == null ? List.of() : List.copyOf(pages);
        managementApis = managementApis == null ? List.of() : List.copyOf(managementApis);
        curlExamples = curlExamples == null ? List.of() : List.copyOf(curlExamples);
        managementNotes = managementNotes == null ? List.of() : List.copyOf(managementNotes);
        Map<String, Map<String, Object>> copy = new LinkedHashMap<>();
        if (schemas != null) {
            for (Map.Entry<String, Map<String, Object>> entry : schemas.entrySet()) {
                copy.put(entry.getKey(), Collections.unmodifiableMap(
                        new LinkedHashMap<>(entry.getValue())));
            }
        }
        schemas = Collections.unmodifiableMap(copy);
    }

    public PluginPresentation(List<ModeView> modes, List<PageView> pages,
            List<ManagementApiView> managementApis, List<CurlExampleView> curlExamples,
            List<String> managementNotes) {
        this(modes, pages, managementApis, curlExamples, managementNotes, Map.of());
    }

    public PluginPresentation(List<ModeView> modes, List<PageView> pages) {
        this(modes, pages, List.of(), List.of(), List.of());
    }

    public PluginPresentation(List<ModeView> modes) {
        this(modes, List.of());
    }
}
