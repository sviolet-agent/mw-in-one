package io.mwone.core.plugin;

import java.util.Map;

/**
 * One query or path parameter of an AI/CLI management API.
 *
 * @param name parameter name
 * @param in {@code path} or {@code query}
 * @param required whether the parameter must be supplied
 * @param description human-readable meaning
 * @param example example value as it appears in the URL
 */
public record ParameterView(String name, String in, boolean required, String description, String example) {

    public ParameterView {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("parameter name must not be blank");
        }
        if (!"path".equals(in) && !"query".equals(in)) {
            throw new IllegalArgumentException("unsupported parameter location: " + in);
        }
        description = description == null ? "" : description;
    }

    /** Minimal JSON Schema for a URL parameter. */
    public Map<String, Object> schema() {
        return Map.of("type", "string");
    }
}