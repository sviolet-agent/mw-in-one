package io.mwone.core.plugin;

import java.util.Map;

/**
 * One HTTP response documented for a management API.
 *
 * @param status HTTP status code as text (for example {@code 200} or {@code 404})
 * @param description meaning of the response
 * @param example JSON example (usually a map or array); may be {@code null}
 * @param schema JSON Schema for the response body; may be {@code null}
 */
public record ResponseView(String status, String description, Object example,
        Map<String, Object> schema) {

    public ResponseView {
        if (status == null || !status.matches("[1-5][0-9]{2}")) {
            throw new IllegalArgumentException("response status must be a three-digit HTTP status: " + status);
        }
        description = description == null ? "" : description;
        schema = schema == null ? null
                : java.util.Collections.unmodifiableMap(new java.util.LinkedHashMap<>(schema));
    }
}
