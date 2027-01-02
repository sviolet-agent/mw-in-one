package io.mwone.plugins.apollo;

import io.mwone.core.plugin.ApiSchemas;
import io.mwone.core.plugin.CurlExampleView;
import io.mwone.core.plugin.ManagementApiView;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * AI/CLI management API documentation for the Apollo plugin. Kept separate from the
 * presentation wiring so request/response examples and schemas stay in one place.
 */
final class ApolloManagementDocs {

    private ApolloManagementDocs() {
    }

    static List<ManagementApiView> apis() {
        List<ManagementApiView> apis = new ArrayList<>();
        apis.add(listApi());
        apis.add(getApi());
        apis.add(publishApi());
        apis.add(deleteApi());
        return apis;
    }

    static List<CurlExampleView> examples() {
        return List.of(
                new CurlExampleView("Publish prefix1.aaa=hello to demo-app/default/application",
                        "curl -sS -X PUT '{{indexUrl}}/api/plugins/apollo-3/configs/demo-app/default/application' "
                                + "-H 'Content-Type: application/json' -H 'Accept: application/json' "
                                + "-d '{\"content\":\"prefix1.aaa=hello\"}'"),
                new CurlExampleView("Read the published config back (summary fields are in GET /configs)",
                        "curl -sS '{{indexUrl}}/api/plugins/apollo-3/configs/demo-app/default/application'"),
                new CurlExampleView("Delete the config for test isolation",
                        "curl -sS -X DELETE '{{indexUrl}}/api/plugins/apollo-3/configs/demo-app/default/application'"));
    }

    static List<String> notes() {
        List<String> notes = new ArrayList<>();
        notes.add("Format selection: namespace without a suffix or ending in .properties is a properties "
                + "namespace; .yaml, .yml, .json, .txt and .xml are raw file namespaces. Other suffixes fall back "
                + "to properties. An explicit request body field \"format\" (properties|yaml|yml|json|txt|xml) "
                + "overrides the namespace-derived format.");
        notes.add("Namespace canonicalization: a trailing .properties is stripped, so application and "
                + "application.properties address the same config; namespace/appId/cluster each match "
                + "[A-Za-z0-9._-]+ and are at most 128 characters. Content is UTF-8 and at most 2 MB.");
        notes.add("Properties parsing for properties namespaces: lines starting with # or ! are comments; the "
                + "first unescaped =, : or whitespace separates key/value; a trailing backslash continues the "
                + "logical line; \\t, \\n, \\r, \\f and \\uXXXX escapes are decoded; a later duplicate key wins. "
                + "File namespaces are stored verbatim and returned by Config Service as configurations.content "
                + "instead of a parsed map.");
        notes.add("releaseKey format: <updatedAt epoch millis>-<first 16 lowercase hex chars of SHA-256(content)>"
                + "-<releaseId>. releaseId is a process-wide monotonically increasing counter restored from "
                + "configs.json. Every publish (even with identical content) gets a new releaseId and releaseKey.");
        notes.add("Long polling: after a successful publish, matching GET /notifications/v2 waiters on Config "
                + "Service ports are woken immediately with [{\"namespaceName\":...,\"notificationId\":...}]; "
                + "waiters with no change receive 304 after long-poll-timeout-ms (default 60000). DELETE does not "
                + "notify waiters. A client that had cached a value sees 404 on its next Config Service read.");
        notes.add("Persistence: configs are written to <data-dir>/configs.json when data-dir is non-blank; "
                + "leaving data-dir blank keeps them in memory only. DELETE is idempotent and returns deleted=false "
                + "when the exact config does not exist.");
        return notes;
    }

    private static ManagementApiView listApi() {
        Map<String, Object> summaryExample = summaryExample();
        return ManagementApiView.builder("listApolloConfigs", "GET", "/api/plugins/apollo-3/configs")
                .summary("List published Apollo configs (metadata only, no content)")
                .description("Returns summaries sorted by appId, cluster, namespace. Use the detail endpoint to "
                        + "read content. The list is not paginated.")
                .acceptJson()
                .response("200", "Config summaries", list(summaryExample), ApiSchemas.array(summarySchema()))
                .build();
    }

    private static ManagementApiView getApi() {
        Map<String, Object> detail = detailExample();
        return ManagementApiView.builder("getApolloConfig", "GET",
                        "/api/plugins/apollo-3/configs/{appId}/{cluster}/{namespace}")
                .summary("Read one Apollo config including its raw content")
                .description("Exact lookup by appId, cluster and namespace (no default-cluster fallback). "
                        + "Use this instead of a Config Service data-plane read when you need management fields "
                        + "such as format, size and updatedAt.")
                .pathParam("appId", "Apollo appId", "demo-app")
                .pathParam("cluster", "Apollo cluster", "default")
                .pathParam("namespace", "Namespace (application and application.properties are equivalent)",
                        "application")
                .acceptJson()
                .response("200", "Config detail", detail, detailSchema())
                .response("400", "Invalid appId, cluster or namespace token", errorExample("namespace 只能包含字母、数字、点、下划线和中划线: bad$name"))
                .response("404", "Exact config does not exist", Map.of("error", "配置不存在"))
                .build();
    }

    private static ManagementApiView publishApi() {
        Map<String, Object> requestExample = new LinkedHashMap<>();
        requestExample.put("content", "prefix1.aaa=hello\nprefix1.bbb=world");
        Map<String, Object> detail = detailExample();
        return ManagementApiView.builder("publishApolloConfig", "PUT",
                        "/api/plugins/apollo-3/configs/{appId}/{cluster}/{namespace}")
                .summary("Create or replace an Apollo config and notify long-polling clients")
                .description("Body content defaults to the empty string when omitted. Optional format overrides "
                        + "the namespace-derived format. Publishing allocates a new releaseId, persists the store "
                        + "(when persistence is enabled), generates a new releaseKey, and immediately wakes matching "
                        + "/notifications/v2 long-poll waiters on every Config Service port. Identical content still "
                        + "produces a new releaseKey.")
                .pathParam("appId", "Apollo appId", "demo-app")
                .pathParam("cluster", "Apollo cluster", "default")
                .pathParam("namespace", "Namespace; suffix selects format unless format is supplied", "application")
                .jsonHeaders()
                .requestBody(true, requestExample, publishRequestSchema())
                .response("200", "Config published; returns the new detail incl. releaseKey", detail, detailSchema())
                .response("400", "Invalid input (format, token, namespace or content over 2 MB)",
                        errorExample("format 只能为 properties、yaml、yml、json、txt 或 xml: toml"))
                .response("500", "Persistence write failed; the in-memory change is rolled back",
                        errorExample("Apollo 配置持久化失败: ..."))
                .build();
    }

    private static ManagementApiView deleteApi() {
        Map<String, Object> deleted = new LinkedHashMap<>();
        deleted.put("deleted", true);
        deleted.put("appId", "demo-app");
        deleted.put("cluster", "default");
        deleted.put("namespace", "application");
        return ManagementApiView.builder("deleteApolloConfig", "DELETE",
                        "/api/plugins/apollo-3/configs/{appId}/{cluster}/{namespace}")
                .summary("Delete/reset one Apollo config for test isolation")
                .description("Deletes the exact config from memory and the persistence file. Idempotent: when no "
                        + "exact config exists the call still returns 200 with deleted=false. Does not notify "
                        + "long-poll waiters; the next Config Service read returns 404, and a later publish creates "
                        + "a fresh releaseKey.")
                .pathParam("appId", "Apollo appId", "demo-app")
                .pathParam("cluster", "Apollo cluster", "default")
                .pathParam("namespace", "Namespace to delete", "application")
                .acceptJson()
                .response("200", "Deletion result; deleted is true when a config was removed", deleted,
                        ApiSchemas.object(new LinkedHashMap<>(Map.of(
                                "deleted", ApiSchemas.bool(),
                                "appId", ApiSchemas.string(),
                                "cluster", ApiSchemas.string(),
                                "namespace", ApiSchemas.string())),
                                "deleted", "appId", "cluster", "namespace"))
                .response("400", "Invalid appId, cluster or namespace token",
                        errorExample("cluster 只能包含字母、数字、点、下划线和中划线，且不超过 128 字符: bad$cluster"))
                .build();
    }

    private static Map<String, Object> errorExample(String message) {
        Map<String, Object> error = new LinkedHashMap<>();
        error.put("error", message);
        return error;
    }

    private static Map<String, Object> summaryExample() {
        Map<String, Object> view = new LinkedHashMap<>();
        view.put("appId", "demo-app");
        view.put("cluster", "default");
        view.put("namespace", "application");
        view.put("format", "properties");
        view.put("formatName", "Properties (key=value)");
        view.put("releaseKey", "1767250000000-6a0f3d9c2b1c4e77-1");
        view.put("updatedAt", 1767250000000L);
        view.put("size", 18);
        return view;
    }

    private static Map<String, Object> detailExample() {
        Map<String, Object> view = new LinkedHashMap<>(summaryExample());
        Map<String, Object> ordered = new LinkedHashMap<>();
        ordered.put("appId", view.get("appId"));
        ordered.put("cluster", view.get("cluster"));
        ordered.put("namespace", view.get("namespace"));
        ordered.put("format", view.get("format"));
        ordered.put("formatName", view.get("formatName"));
        ordered.put("content", "prefix1.aaa=hello");
        ordered.put("releaseKey", view.get("releaseKey"));
        ordered.put("updatedAt", view.get("updatedAt"));
        ordered.put("size", view.get("size"));
        return ordered;
    }

    private static Map<String, Object> summarySchema() {
        Map<String, Object> props = new LinkedHashMap<>();
        props.put("appId", ApiSchemas.string());
        props.put("cluster", ApiSchemas.string());
        props.put("namespace", ApiSchemas.string());
        props.put("format", ApiSchemas.enumString(List.of("properties", "yaml", "yml", "json", "txt", "xml")));
        props.put("formatName", ApiSchemas.string());
        props.put("releaseKey", ApiSchemas.string());
        props.put("updatedAt", ApiSchemas.integer("last publish time, epoch millis"));
        props.put("size", ApiSchemas.integer("content length in UTF-16 code units"));
        return ApiSchemas.object(props, "appId", "cluster", "namespace", "format", "formatName",
                "releaseKey", "updatedAt", "size");
    }

    private static Map<String, Object> detailSchema() {
        Map<String, Object> props = new LinkedHashMap<>();
        props.put("appId", ApiSchemas.string());
        props.put("cluster", ApiSchemas.string());
        props.put("namespace", ApiSchemas.string());
        props.put("format", ApiSchemas.enumString(List.of("properties", "yaml", "yml", "json", "txt", "xml")));
        props.put("formatName", ApiSchemas.string());
        props.put("content", ApiSchemas.string("raw stored content"));
        props.put("releaseKey", ApiSchemas.string());
        props.put("updatedAt", ApiSchemas.integer("last publish time, epoch millis"));
        props.put("size", ApiSchemas.integer("content length in UTF-16 code units"));
        return ApiSchemas.object(props, "appId", "cluster", "namespace", "format", "formatName",
                "content", "releaseKey", "updatedAt", "size");
    }

    private static Map<String, Object> publishRequestSchema() {
        Map<String, Object> props = new LinkedHashMap<>();
        props.put("content", ApiSchemas.string("config content; omitted/null means empty string"));
        props.put("format", ApiSchemas.enumString(List.of("properties", "yaml", "yml", "json", "txt", "xml")));
        return ApiSchemas.object(props, "content");
    }

    private static List<Map<String, Object>> list(Map<String, Object> value) {
        return List.of(value);
    }
}