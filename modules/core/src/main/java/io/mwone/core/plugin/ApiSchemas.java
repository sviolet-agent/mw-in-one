package io.mwone.core.plugin;

import java.util.Map;

/**
 * Small helpers for writing inline JSON Schema fragments used by management API docs.
 */
public final class ApiSchemas {

    private ApiSchemas() {
    }

    public static Map<String, Object> string() {
        return Map.of("type", "string");
    }

    public static Map<String, Object> string(String description) {
        return Map.of("type", "string", "description", description);
    }

    public static Map<String, Object> integer() {
        return Map.of("type", "integer");
    }

    public static Map<String, Object> integer(String description) {
        return Map.of("type", "integer", "description", description);
    }

    public static Map<String, Object> number() {
        return Map.of("type", "number");
    }

    public static Map<String, Object> bool() {
        return Map.of("type", "boolean");
    }

    public static Map<String, Object> bool(String description) {
        return Map.of("type", "boolean", "description", description);
    }

    public static Map<String, Object> object(Map<String, Object> properties, String... required) {
        Map<String, Object> schema = new java.util.LinkedHashMap<>();
        schema.put("type", "object");
        schema.put("properties", properties);
        if (required != null && required.length > 0) {
            schema.put("required", java.util.List.of(required));
        }
        return schema;
    }

    public static Map<String, Object> array(Map<String, Object> items) {
        Map<String, Object> schema = new java.util.LinkedHashMap<>();
        schema.put("type", "array");
        schema.put("items", items);
        return schema;
    }

    public static Map<String, Object> enumString(java.util.List<String> values) {
        Map<String, Object> schema = new java.util.LinkedHashMap<>();
        schema.put("type", "string");
        schema.put("enum", values);
        return schema;
    }

    public static Map<String, Object> nullable(Map<String, Object> schema) {
        Map<String, Object> copy = new java.util.LinkedHashMap<>(schema);
        copy.put("nullable", true);
        return copy;
    }

    /** Reference to a reusable schema published under OpenAPI {@code components.schemas}. */
    public static Map<String, Object> ref(String componentName) {
        return Map.of("$ref", "#/components/schemas/" + componentName);
    }
}
