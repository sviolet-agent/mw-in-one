package io.mwone.core.plugin;

import java.util.ArrayList;
import java.util.List;

/**
 * Machine-readable documentation of one management API exposed on the index server for
 * AI agents and CLI automation. The same description feeds {@code /llms.txt},
 * {@code /api/manifest} and {@code /api/openapi.json}.
 */
public record ManagementApiView(
        String operationId,
        String method,
        String path,
        String summary,
        String description,
        List<ParameterView> parameters,
        List<HeaderView> headers,
        BodyView requestBody,
        List<ResponseView> responses) {

    public ManagementApiView {
        if (operationId == null || operationId.isBlank()) {
            throw new IllegalArgumentException("operationId must not be blank");
        }
        if (method == null || !method.matches("[A-Z]+")) {
            throw new IllegalArgumentException("method must be upper-case: " + method);
        }
        if (path == null || !path.startsWith("/")) {
            throw new IllegalArgumentException("path must start with '/': " + path);
        }
        if (summary == null || summary.isBlank()) {
            throw new IllegalArgumentException("summary must not be blank");
        }
        description = description == null ? "" : description;
        parameters = parameters == null ? List.of() : List.copyOf(parameters);
        headers = headers == null ? List.of() : List.copyOf(headers);
        responses = responses == null ? List.of() : List.copyOf(responses);
    }

    public static Builder builder(String operationId, String method, String path) {
        return new Builder(operationId, method, path);
    }

    public static final class Builder {

        private final String operationId;
        private final String method;
        private final String path;
        private String summary = "";
        private String description = "";
        private final List<ParameterView> parameters = new ArrayList<>();
        private final List<HeaderView> headers = new ArrayList<>();
        private BodyView requestBody;
        private final List<ResponseView> responses = new ArrayList<>();

        private Builder(String operationId, String method, String path) {
            this.operationId = operationId;
            this.method = method;
            this.path = path;
        }

        public Builder summary(String value) {
            this.summary = value;
            return this;
        }

        public Builder description(String value) {
            this.description = value;
            return this;
        }

        public Builder pathParam(String name, String description, String example) {
            parameters.add(new ParameterView(name, "path", true, description, example));
            return this;
        }

        public Builder queryParam(String name, boolean required, String description, String example) {
            parameters.add(new ParameterView(name, "query", required, description, example));
            return this;
        }

        public Builder header(String name, String value) {
            headers.add(new HeaderView(name, value));
            return this;
        }

        public Builder jsonHeaders() {
            headers.add(new HeaderView("Accept", "application/json"));
            headers.add(new HeaderView("Content-Type", "application/json"));
            return this;
        }

        public Builder acceptJson() {
            headers.add(new HeaderView("Accept", "application/json"));
            return this;
        }

        public Builder requestBody(boolean required, java.util.Map<String, Object> example,
                java.util.Map<String, Object> schema) {
            this.requestBody = new BodyView(required, example, schema);
            return this;
        }

        public Builder response(String status, String description, Object example,
                java.util.Map<String, Object> schema) {
            responses.add(new ResponseView(status, description, example, schema));
            return this;
        }

        public Builder response(String status, String description, Object example) {
            responses.add(new ResponseView(status, description, example, null));
            return this;
        }

        public ManagementApiView build() {
            return new ManagementApiView(operationId, method, path, summary, description, parameters, headers,
                    requestBody, responses);
        }
    }
}
