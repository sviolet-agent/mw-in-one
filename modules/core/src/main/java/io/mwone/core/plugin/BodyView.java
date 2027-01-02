package io.mwone.core.plugin;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * JSON request body documentation for a management API.
 *
 * @param required whether a body is required
 * @param example JSON example as a map (serialized as-is)
 * @param schema JSON Schema for the body, or {@code null} to omit it
 */
public record BodyView(boolean required, Map<String, Object> example, Map<String, Object> schema) {

    public BodyView {
        example = immutable(example);
        schema = immutable(schema);
    }

    private static Map<String, Object> immutable(Map<String, Object> value) {
        return value == null ? null : Collections.unmodifiableMap(new LinkedHashMap<>(value));
    }
}
