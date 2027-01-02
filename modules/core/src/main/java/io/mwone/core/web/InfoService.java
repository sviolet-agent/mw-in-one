package io.mwone.core.web;

import io.mwone.core.config.SimProperties;
import io.mwone.core.plugin.ApiErrors;
import io.mwone.core.plugin.ApiSchemas;
import io.mwone.core.plugin.BodyView;
import io.mwone.core.plugin.CurlExampleView;
import io.mwone.core.plugin.EndpointView;
import io.mwone.core.plugin.HeaderView;
import io.mwone.core.plugin.ManagementApiView;
import io.mwone.core.plugin.ModeView;
import io.mwone.core.plugin.PageView;
import io.mwone.core.plugin.ParameterView;
import io.mwone.core.plugin.PluginDescriptor;
import io.mwone.core.plugin.PluginPresentation;
import io.mwone.core.plugin.PluginRegistry;
import io.mwone.core.plugin.ResolvedNode;
import io.mwone.core.plugin.ResponseView;
import io.mwone.core.plugin.SnippetView;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import tools.jackson.databind.ObjectMapper;

/**
 * Builds the index page JSON, the AI manifest JSON, the plain-text {@code /llms.txt}
 * and the generated OpenAPI 3.0 document for management APIs.
 * Every address is generated from the host of the current request, so the same page works
 * through localhost, a LAN IP or a reverse proxy.
 */
public class InfoService {

    public static final String NOTICE =
            "Local development simulator, NOT a production middleware. Data lives in memory and is lost on restart; "
                    + "clusters are address-level only (nodes share one state, no replication, no failover).";

    public static final String MANAGEMENT_NOTICE =
            "HTML management pages are for humans only. AI agents and CLI automation should use the JSON "
                    + "management APIs on the index port (or read /api/openapi.json) instead of parsing page scripts.";

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final PluginRegistry registry;
    private final SimProperties properties;

    public InfoService(PluginRegistry registry, SimProperties properties) {
        this.registry = registry;
        this.properties = properties;
    }

    public String version() {
        String version = InfoService.class.getPackage().getImplementationVersion();
        return version == null || version.isBlank() ? "dev" : version;
    }

    public Map<String, Object> overview(String host, int indexPort) {
        Map<String, Object> root = new LinkedHashMap<>();
        root.put("name", "mw-in-one");
        root.put("version", version());
        root.put("notice", NOTICE);
        root.put("indexUrl", httpUrl(host, indexPort, "/"));
        root.put("host", host);
        root.put("indexPort", indexPort);
        root.put("advertisedHostForced", properties.getAdvertisedHost() != null
                && !properties.getAdvertisedHost().isBlank());
        root.put("plugins", pluginViews(host, indexPort));
        return root;
    }

    public Map<String, Object> manifest(String host, int indexPort) {
        String base = baseUrl(host, indexPort);
        Map<String, Object> root = new LinkedHashMap<>();
        root.put("name", "mw-in-one");
        root.put("version", version());
        root.put("description", "Single-process local middleware simulator for development: "
                + "one JAR exposing Redis, Apache Apollo config service and Eureka registry on multiple ports.");
        root.put("notice", NOTICE);
        root.put("indexUrl", base);
        root.put("index", base + "/");
        root.put("llmsTxt", httpUrl(host, indexPort, "/llms.txt"));
        root.put("openapi", httpUrl(host, indexPort, "/api/openapi.json"));
        root.put("managementNotice", MANAGEMENT_NOTICE);
        root.put("managementApis", allManagementApis(host));
        root.put("managementExamples", managementExamples(host, indexPort));
        root.put("managementNotes", managementNotes(host));
        root.put("schemas", allSchemas(host));
        root.put("usage", "Prefer these endpoints for local development. For management operations use the JSON "
                + "management APIs (method, path, headers, request/response examples and error shape are listed in "
                + "managementApis and /api/openapi.json). Unsupported operations return standard protocol errors; "
                + "fall back to a real middleware if you need production features.");
        root.put("plugins", pluginViews(host, indexPort));
        return root;
    }

    public String llmsText(String host, int indexPort) {
        StringBuilder sb = new StringBuilder(8192);
        String base = baseUrl(host, indexPort);
        sb.append("# mw-in-one ").append(version()).append(" - local middleware simulator\n\n");
        sb.append("indexUrl: ").append(base).append('\n');
        sb.append("manifestUrl: ").append(httpUrl(host, indexPort, "/api/manifest")).append('\n');
        sb.append("openapiUrl: ").append(httpUrl(host, indexPort, "/api/openapi.json")).append('\n');
        sb.append("llmsTxtUrl: ").append(httpUrl(host, indexPort, "/llms.txt")).append("\n\n");
        sb.append("> ").append(NOTICE).append('\n');
        sb.append("> ").append(MANAGEMENT_NOTICE).append("\n\n");

        appendManagementSection(sb, host, indexPort);

        for (String id : registry.pluginIds()) {
            PluginDescriptor descriptor = registry.descriptor(id);
            PluginPresentation presentation = registry.present(id, host);
            sb.append("## ").append(descriptor.name()).append(" (").append(descriptor.id()).append(") ")
                    .append(descriptor.version()).append('\n');
            sb.append(descriptor.summary()).append('\n');
            for (ModeView mode : presentation.modes()) {
                sb.append("### Mode: ").append(mode.name());
                if (!mode.summary().isBlank()) {
                    sb.append(" - ").append(mode.summary());
                }
                sb.append('\n');
                for (EndpointView endpoint : mode.endpoints()) {
                    sb.append("- ").append(endpoint.label()).append(": ").append(endpoint.value()).append('\n');
                }
                for (SnippetView snippet : mode.snippets()) {
                    sb.append(snippet.title()).append(":\n```properties\n").append(snippet.content()).append("\n```\n");
                }
            }
            sb.append("Supported: ").append(String.join("; ", descriptor.supported())).append('\n');
            if (!descriptor.unsupported().isEmpty()) {
                sb.append("Not supported: ").append(String.join("; ", descriptor.unsupported())).append('\n');
            }
            if (!descriptor.limitations().isEmpty()) {
                sb.append("Limitations: ").append(String.join("; ", descriptor.limitations())).append('\n');
            }
            if (!presentation.managementApis().isEmpty() || !presentation.curlExamples().isEmpty()) {
                sb.append("### AI/CLI quick start (curl)\n");
                if (!presentation.managementApis().isEmpty()) {
                    sb.append("Detailed API contracts are in the Management APIs section above and ")
                            .append(httpUrl(host, indexPort, "/api/openapi.json")).append(".\n");
                }
                for (CurlExampleView example : presentation.curlExamples()) {
                    sb.append(example.title()).append(":\n```bash\n")
                            .append(expandExample(example.command(), base)).append("\n```\n");
                }
                if (!presentation.curlExamples().isEmpty() && !presentation.pages().isEmpty()) {
                    sb.append("The HTML page below is for humans; prefer the management API for automation.\n");
                }
            }
            for (PageView page : presentation.pages()) {
                sb.append("Manage (HTML for humans): ").append(httpUrl(host, indexPort, page.path()))
                        .append(" (").append(page.title()).append(")\n");
            }
            sb.append('\n');
        }
        return sb.toString();
    }

    private void appendManagementSection(StringBuilder sb, String host, int indexPort) {
        String base = baseUrl(host, indexPort);
        sb.append("## 管理 API（Management APIs for AI/CLI）\n\n");
        sb.append("Base URL: ").append(base).append('\n');
        sb.append("OpenAPI 3.0: ").append(httpUrl(host, indexPort, "/api/openapi.json")).append('\n');
        sb.append("All management APIs listen on the index port only. Requests and responses use JSON UTF-8. ")
                .append("Error responses are JSON objects such as {\"code\":\"bad_request\",\"message\":\"...\"} ")
                .append("with an HTTP 4xx or 5xx status; code is a machine-readable value such as bad_request, ")
                .append("not_found or internal_error. The schema is published as components.schemas.ErrorResponse ")
                .append("in OpenAPI. No authentication is required ")
                .append("for management APIs.\n\n");
        sb.append("Every address and example below is generated from the Host, X-Forwarded-Host or Forwarded ")
                .append("header of the current request (or sim.advertised-host when configured). When you access ")
                .append("mw-in-one through another host name or IP, reload /llms.txt, /api/manifest or ")
                .append("/api/openapi.json through that host so the generated URLs match.\n\n");

        List<String> withApis = new ArrayList<>();
        for (String id : registry.pluginIds()) {
            PluginPresentation presentation = registry.present(id, host);
            if (presentation.managementApis().isEmpty()) {
                continue;
            }
            withApis.add(id);
            PluginDescriptor descriptor = registry.descriptor(id);
            sb.append("### ").append(descriptor.name()).append(" (").append(id).append(")\n\n");
            for (ManagementApiView api : presentation.managementApis()) {
                sb.append("#### ").append(api.method()).append(' ').append(api.path()).append(" - ")
                        .append(api.summary()).append('\n');
                if (!api.description().isBlank()) {
                    sb.append(api.description()).append('\n');
                }
                if (!api.headers().isEmpty()) {
                    sb.append("Headers: ");
                    List<String> headers = new ArrayList<>();
                    for (HeaderView header : api.headers()) {
                        headers.add("`" + header.name() + ": " + header.value() + "`");
                    }
                    sb.append(String.join(", ", headers)).append('\n');
                }
                if (!api.parameters().isEmpty()) {
                    sb.append("Parameters:\n");
                    for (ParameterView parameter : api.parameters()) {
                        sb.append("- `").append(parameter.name()).append("` (").append(parameter.in())
                                .append(parameter.required() ? ", required" : ", optional").append("): ")
                                .append(parameter.description());
                        if (parameter.example() != null && !parameter.example().isBlank()) {
                            sb.append(" Example: `").append(parameter.example()).append('`');
                        }
                        sb.append('\n');
                    }
                }
                if (api.requestBody() != null) {
                    BodyView body = api.requestBody();
                    sb.append("Request body").append(body.required() ? " (required)" : " (optional)").append(":\n");
                    appendJsonBlock(sb, body.example());
                } else {
                    sb.append("Request body: none\n");
                }
                for (ResponseView response : api.responses()) {
                    sb.append("Response ").append(response.status()).append(": ")
                            .append(response.description()).append('\n');
                    if (response.example() != null) {
                        appendJsonBlock(sb, response.example());
                    }
                }
                sb.append('\n');
            }
            if (!presentation.managementNotes().isEmpty()) {
                sb.append("Notes:\n");
                for (String note : presentation.managementNotes()) {
                    sb.append("- ").append(note).append('\n');
                }
                sb.append('\n');
            }
        }
        if (withApis.isEmpty()) {
            sb.append("No plugin exposes an index-port management API in this build.\n\n");
        } else {
            List<String> withoutApis = new ArrayList<>();
            for (String id : registry.pluginIds()) {
                if (!withApis.contains(id)) {
                    withoutApis.add(id);
                }
            }
            if (!withoutApis.isEmpty()) {
                sb.append("Plugins without an index-port management API (use their protocol endpoints in the ")
                        .append("sections below): ").append(String.join(", ", withoutApis)).append(".\n\n");
            }
        }
    }

    private static void appendJsonBlock(StringBuilder sb, Object value) {
        if (value == null) {
            return;
        }
        sb.append("```json\n");
        try {
            sb.append(MAPPER.writerWithDefaultPrettyPrinter().writeValueAsString(value));
        } catch (RuntimeException e) {
            sb.append(String.valueOf(value));
        }
        sb.append("\n```\n");
    }

    public List<Map<String, Object>> pluginViews(String host, int indexPort) {
        String base = baseUrl(host, indexPort);
        List<Map<String, Object>> plugins = new ArrayList<>();
        for (String id : registry.pluginIds()) {
            PluginDescriptor descriptor = registry.descriptor(id);
            PluginPresentation presentation = registry.present(id, host);
            Map<String, Object> view = new LinkedHashMap<>();
            view.put("id", descriptor.id());
            view.put("name", descriptor.name());
            view.put("version", descriptor.version());
            view.put("summary", descriptor.summary());
            view.put("supported", descriptor.supported());
            view.put("unsupported", descriptor.unsupported());
            view.put("limitations", descriptor.limitations());

            List<Map<String, Object>> modes = new ArrayList<>();
            for (ModeView mode : presentation.modes()) {
                Map<String, Object> modeView = new LinkedHashMap<>();
                modeView.put("id", mode.id());
                modeView.put("name", mode.name());
                modeView.put("summary", mode.summary());
                List<Map<String, String>> endpoints = new ArrayList<>();
                for (EndpointView endpoint : mode.endpoints()) {
                    Map<String, String> e = new LinkedHashMap<>();
                    e.put("label", endpoint.label());
                    e.put("value", endpoint.value());
                    endpoints.add(e);
                }
                modeView.put("endpoints", endpoints);
                List<Map<String, String>> snippets = new ArrayList<>();
                for (SnippetView snippet : mode.snippets()) {
                    Map<String, String> s = new LinkedHashMap<>();
                    s.put("title", snippet.title());
                    s.put("content", snippet.content());
                    snippets.add(s);
                }
                modeView.put("snippets", snippets);
                modes.add(modeView);
            }
            view.put("modes", modes);

            List<Map<String, String>> pages = new ArrayList<>();
            for (PageView page : presentation.pages()) {
                Map<String, String> p = new LinkedHashMap<>();
                p.put("title", page.title());
                p.put("path", page.path());
                p.put("description", page.description());
                pages.add(p);
            }
            view.put("pages", pages);

            view.put("managementApis", apiMaps(id, presentation));
            view.put("managementExamples", exampleMaps(base, presentation));
            view.put("managementNotes", presentation.managementNotes());

            List<Map<String, Object>> nodes = new ArrayList<>();
            for (ResolvedNode node : registry.nodesOf(id)) {
                Map<String, Object> n = new LinkedHashMap<>();
                n.put("key", node.key());
                n.put("role", node.role());
                n.put("transport", node.transport().name());
                n.put("port", node.port());
                n.put("description", node.description());
                nodes.add(n);
            }
            view.put("nodes", nodes);
            plugins.add(view);
        }
        return plugins;
    }

    private List<Map<String, Object>> allManagementApis(String host) {
        List<Map<String, Object>> result = new ArrayList<>();
        for (String id : registry.pluginIds()) {
            PluginPresentation presentation = registry.present(id, host);
            result.addAll(apiMaps(id, presentation));
        }
        return result;
    }

    private static List<Map<String, Object>> apiMaps(String pluginId, PluginPresentation presentation) {
        List<Map<String, Object>> apis = new ArrayList<>();
        for (ManagementApiView api : presentation.managementApis()) {
            Map<String, Object> view = new LinkedHashMap<>();
            view.put("pluginId", pluginId);
            view.put("operationId", api.operationId());
            view.put("method", api.method());
            view.put("path", api.path());
            view.put("summary", api.summary());
            view.put("description", api.description());

            List<Map<String, Object>> headers = new ArrayList<>();
            for (HeaderView header : api.headers()) {
                Map<String, Object> h = new LinkedHashMap<>();
                h.put("name", header.name());
                h.put("value", header.value());
                headers.add(h);
            }
            view.put("headers", headers);

            List<Map<String, Object>> parameters = new ArrayList<>();
            for (ParameterView parameter : api.parameters()) {
                Map<String, Object> p = new LinkedHashMap<>();
                p.put("name", parameter.name());
                p.put("in", parameter.in());
                p.put("required", parameter.required());
                p.put("description", parameter.description());
                p.put("example", parameter.example());
                p.put("schema", parameter.schema());
                parameters.add(p);
            }
            view.put("parameters", parameters);

            if (api.requestBody() == null) {
                view.put("requestBody", null);
            } else {
                BodyView body = api.requestBody();
                Map<String, Object> b = new LinkedHashMap<>();
                b.put("required", body.required());
                b.put("contentType", "application/json");
                b.put("example", body.example());
                b.put("schema", body.schema());
                view.put("requestBody", b);
            }

            List<Map<String, Object>> responses = new ArrayList<>();
            for (ResponseView response : api.responses()) {
                Map<String, Object> r = new LinkedHashMap<>();
                r.put("status", response.status());
                r.put("description", response.description());
                r.put("example", response.example());
                r.put("schema", response.schema());
                responses.add(r);
            }
            view.put("responses", responses);
            apis.add(view);
        }
        return apis;
    }

    private Map<String, Object> managementExamples(String host, int indexPort) {
        String base = baseUrl(host, indexPort);
        Map<String, Object> result = new LinkedHashMap<>();
        for (String id : registry.pluginIds()) {
            PluginPresentation presentation = registry.present(id, host);
            List<Map<String, Object>> examples = exampleMaps(base, presentation);
            if (!examples.isEmpty()) {
                result.put(id, examples);
            }
        }
        return result;
    }

    private List<Map<String, Object>> exampleMaps(String base, PluginPresentation presentation) {
        List<Map<String, Object>> examples = new ArrayList<>();
        for (CurlExampleView example : presentation.curlExamples()) {
            Map<String, Object> view = new LinkedHashMap<>();
            view.put("title", example.title());
            view.put("command", expandExample(example.command(), base));
            examples.add(view);
        }
        return examples;
    }

    private Map<String, Object> managementNotes(String host) {
        Map<String, Object> result = new LinkedHashMap<>();
        for (String id : registry.pluginIds()) {
            PluginPresentation presentation = registry.present(id, host);
            if (!presentation.managementNotes().isEmpty()) {
                result.put(id, presentation.managementNotes());
            }
        }
        return result;
    }

    private static String expandExample(String command, String base) {
        return command.replace("{{indexUrl}}", base);
    }

    public Map<String, Object> openApi(String host, int indexPort) {
        String base = baseUrl(host, indexPort);
        Map<String, Object> root = new LinkedHashMap<>();
        root.put("openapi", "3.0.3");

        Map<String, Object> info = new LinkedHashMap<>();
        info.put("title", "mw-in-one management APIs");
        info.put("version", version());
        info.put("description", "AI/CLI management APIs for the local middleware simulator. HTML pages are for "
                + "humans only; prefer these JSON APIs. Management error responses use "
                + "{\"code\":\"...\",\"message\":\"...\"} with schema components.schemas.ErrorResponse. " + NOTICE);
        root.put("info", info);

        List<Map<String, Object>> servers = new ArrayList<>();
        Map<String, Object> server = new LinkedHashMap<>();
        server.put("url", base);
        server.put("description", "Generated from the current request Host / X-Forwarded-Host / Forwarded header "
                + "(or sim.advertised-host when configured). Re-fetch this document through the host or IP you "
                + "will call to get matching server URLs.");
        servers.add(server);
        root.put("servers", servers);

        List<Map<String, Object>> tags = new ArrayList<>();
        Map<String, Object> paths = new LinkedHashMap<>();
        for (String id : registry.pluginIds()) {
            PluginPresentation presentation = registry.present(id, host);
            if (presentation.managementApis().isEmpty()) {
                continue;
            }
            PluginDescriptor descriptor = registry.descriptor(id);
            Map<String, Object> tag = new LinkedHashMap<>();
            tag.put("name", id);
            tag.put("description", descriptor.summary());
            tags.add(tag);

            for (ManagementApiView api : presentation.managementApis()) {
                @SuppressWarnings("unchecked")
                Map<String, Object> pathItem = (Map<String, Object>) paths.computeIfAbsent(api.path(),
                        k -> new LinkedHashMap<String, Object>());
                Map<String, Object> operation = new LinkedHashMap<>();
                operation.put("tags", List.of(id));
                operation.put("operationId", api.operationId());
                operation.put("summary", api.summary());
                operation.put("description", api.description());

                List<Map<String, Object>> parameters = new ArrayList<>();
                for (ParameterView parameter : api.parameters()) {
                    Map<String, Object> p = new LinkedHashMap<>();
                    p.put("name", parameter.name());
                    p.put("in", parameter.in());
                    p.put("required", parameter.required());
                    p.put("description", parameter.description());
                    if (parameter.example() != null) {
                        p.put("example", parameter.example());
                    }
                    p.put("schema", parameter.schema());
                    parameters.add(p);
                }
                if (!parameters.isEmpty()) {
                    operation.put("parameters", parameters);
                }

                if (api.requestBody() != null) {
                    BodyView body = api.requestBody();
                    Map<String, Object> requestBody = new LinkedHashMap<>();
                    requestBody.put("required", body.required());
                    requestBody.put("content", mediaType(body.example(), body.schema()));
                    operation.put("requestBody", requestBody);
                }

                Map<String, Object> responses = new LinkedHashMap<>();
                boolean hasErrorResponse = false;
                for (ResponseView response : api.responses()) {
                    String status = response.status();
                    boolean errorStatus = status.startsWith("4") || status.startsWith("5");
                    Map<String, Object> r = new LinkedHashMap<>();
                    r.put("description", response.description());
                    Object example = response.example();
                    Map<String, Object> schema = response.schema();
                    if (errorStatus) {
                        hasErrorResponse = true;
                        if (schema == null) {
                            schema = ApiSchemas.ref(ApiErrors.COMPONENT_NAME);
                        }
                        if (example == null) {
                            example = ApiErrors.exampleForStatus(status);
                        }
                    }
                    if (example != null || schema != null) {
                        r.put("content", mediaType(example, schema));
                    }
                    responses.put(status, r);
                }
                if (!hasErrorResponse) {
                    Map<String, Object> defaultError = new LinkedHashMap<>();
                    defaultError.put("description", "Error response (standard error shape)");
                    defaultError.put("content", mediaType(ApiErrors.exampleForStatus("400"),
                            ApiSchemas.ref(ApiErrors.COMPONENT_NAME)));
                    responses.put("default", defaultError);
                }
                operation.put("responses", responses);
                pathItem.put(api.method().toLowerCase(), operation);
            }
        }
        if (!tags.isEmpty()) {
            root.put("tags", tags);
        }
        root.put("paths", paths);
        Map<String, Object> components = new LinkedHashMap<>();
        components.put("schemas", allSchemas(host));
        root.put("components", components);
        root.put("security", List.of());
        return root;
    }

    private Map<String, Object> allSchemas(String host) {
        Map<String, Object> schemas = new LinkedHashMap<>();
        schemas.put(ApiErrors.COMPONENT_NAME, ApiErrors.schema());
        for (String id : registry.pluginIds()) {
            PluginPresentation presentation = registry.present(id, host);
            for (Map.Entry<String, Map<String, Object>> entry : presentation.schemas().entrySet()) {
                Object existing = schemas.get(entry.getKey());
                if (existing != null && !existing.equals(entry.getValue())) {
                    throw new IllegalStateException("Conflicting schema component '" + entry.getKey()
                            + "' while collecting plugin " + id);
                }
                schemas.put(entry.getKey(), entry.getValue());
            }
        }
        return schemas;
    }

    private static Map<String, Object> mediaType(Object example, Map<String, Object> schema) {
        Map<String, Object> media = new LinkedHashMap<>();
        media.put("schema", schema != null ? schema : inferSchema(example));
        if (example != null) {
            media.put("example", example);
        }
        Map<String, Object> content = new LinkedHashMap<>();
        content.put("application/json", media);
        return content;
    }

    private static Map<String, Object> inferSchema(Object example) {
        if (example instanceof List<?>) {
            Map<String, Object> schema = new LinkedHashMap<>();
            schema.put("type", "array");
            schema.put("items", Map.of("type", "object"));
            return schema;
        }
        if (example instanceof Map<?, ?>) {
            return Map.of("type", "object");
        }
        if (example instanceof Number) {
            return Map.of("type", "number");
        }
        if (example instanceof Boolean) {
            return Map.of("type", "boolean");
        }
        return Map.of("type", "string");
    }

    public static String httpUrl(String host, int port, String path) {
        String suffix = path == null || path.isEmpty() ? "/" : path;
        if (!suffix.startsWith("/")) {
            suffix = "/" + suffix;
        }
        return "http://" + host + ":" + port + suffix;
    }

    public static String baseUrl(String host, int port) {
        return "http://" + host + ":" + port;
    }
}
