package io.mwone.core.plugin;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Standard error shape shared by every management API on the index port:
 * {@code {"code":"bad_request","message":"..."}}. The same schema is published in
 * {@code /api/openapi.json} as {@code #/components/schemas/ErrorResponse}.
 */
public final class ApiErrors {

    public static final String BAD_REQUEST = "bad_request";
    public static final String NOT_FOUND = "not_found";
    public static final String INTERNAL_ERROR = "internal_error";
    public static final String COMPONENT_NAME = "ErrorResponse";

    private static final Map<String, Object> SCHEMA = buildSchema();

    private ApiErrors() {
    }

    public static Map<String, Object> body(String code, String message) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("code", code);
        body.put("message", message == null ? "" : message);
        return body;
    }

    public static Map<String, Object> badRequest(String message) {
        return body(BAD_REQUEST, message);
    }

    public static Map<String, Object> notFound(String message) {
        return body(NOT_FOUND, message);
    }

    public static Map<String, Object> internalError(String message) {
        return body(INTERNAL_ERROR, message);
    }

    public static Map<String, Object> schema() {
        return SCHEMA;
    }

    /** A fallback example when an operation documents an error status but no concrete example. */
    public static Map<String, Object> exampleForStatus(String status) {
        if ("404".equals(status)) {
            return notFound("The requested resource was not found");
        }
        if (status != null && status.startsWith("5")) {
            return internalError("Unexpected server error");
        }
        return badRequest("Invalid request parameters");
    }

    private static Map<String, Object> buildSchema() {
        Map<String, Object> props = new LinkedHashMap<>();
        props.put("code", ApiSchemas.string(
                "machine-readable error code (bad_request, not_found or internal_error)"));
        props.put("message", ApiSchemas.string("human-readable error description"));
        Map<String, Object> schema = new LinkedHashMap<>(ApiSchemas.object(props, "code", "message"));
        schema.put("additionalProperties", false);
        return Collections.unmodifiableMap(schema);
    }
}
