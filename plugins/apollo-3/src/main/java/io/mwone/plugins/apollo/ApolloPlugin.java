package io.mwone.plugins.apollo;

import io.mwone.core.plugin.EndpointView;
import io.mwone.core.plugin.ModeView;
import io.mwone.core.plugin.PageView;
import io.mwone.core.plugin.PlanRequest;
import io.mwone.core.plugin.PluginDescriptor;
import io.mwone.core.plugin.PluginPlan;
import io.mwone.core.plugin.PluginPresentation;
import io.mwone.core.plugin.PresentationContext;
import io.mwone.core.plugin.ResolvedNode;
import io.mwone.core.plugin.SimPlugin;
import io.mwone.core.plugin.SnippetView;
import java.util.List;

/**
 * Apollo config-center plugin (Apollo 3.1.0 protocol / apollo-client 2.x).
 */
public class ApolloPlugin implements SimPlugin {

    private static final String HTTP_PREFIX = "/services";

    private final ApolloProperties properties;

    public ApolloPlugin(ApolloProperties properties) {
        this.properties = properties;
    }

    @Override
    public PluginDescriptor descriptor() {
        return new PluginDescriptor(
                "apollo-3",
                "Apollo Config Center",
                "Apollo 3.1.0 line / apollo-client 2.6.0",
                "Apache Apollo Config Service simulator: properties and text namespaces, local file persistence, long-polling notifications, "
                        + "multiple Config/Admin Service ports sharing one store, and a simple config editor on the index server.",
                List.of(
                        "GET /configs/{appId}/{cluster}/{namespace}: properties as key/values, yaml/yml/json/txt/xml as content, 304 on same releaseKey",
                        "GET /notifications/v2 long polling: returns changed namespaces on publish, 304 at timeout",
                        "/services/config, /services/admin, /services/meta meta discovery on every port",
                        "Multiple Config Service and Admin Service ports share one config store (default cluster fallback)",
                        "Index-page editor: publish creates a release and notifies listeners immediately",
                        "AI/CLI management API on the index port: list, detail, publish (optional format) and "
                                + "idempotent delete, batch delete by appId and empty-content reset; OpenAPI and "
                                + "curl examples are exposed via /llms.txt"),
                List.of(
                        "MySQL/Portal, environments, release history/rollback, gray release, approval, permissions",
                        "Public namespaces, dataCenter/label-specific configs, incremental sync (configSyncType)",
                        "Admin Service write APIs, /configfiles/raw endpoints, access-key signatures, TLS"),
                List.of(
                        "Configs persist to data/apollo/configs.json unless data-dir is blank; long-poll waiters are in memory",
                        "appId/cluster/namespace are case-sensitive; namespaces containing '/' are not supported",
                        "Long-poll timeout defaults to 60s; HTTP is plain, no authentication"),
                10);
    }

    @Override
    public PluginPlan plan(PlanRequest request) {
        List<Integer> configPorts = properties.getConfigServicePorts();
        List<Integer> adminPorts = properties.getAdminServicePorts();
        if (configPorts == null || configPorts.isEmpty()) {
            throw new IllegalStateException("sim.plugins.apollo-3.config-service-ports must contain at least one port");
        }
        if (adminPorts == null || adminPorts.isEmpty()) {
            throw new IllegalStateException("sim.plugins.apollo-3.admin-service-ports must contain at least one port");
        }
        PluginPlan.Builder builder = PluginPlan.builder();
        int index = 1;
        for (Integer port : configPorts) {
            builder.http("config-" + index, "config-service", requirePort(port, "config-service-ports"),
                    "Apollo Config Service", "/configs", "/notifications", HTTP_PREFIX);
            index++;
        }
        index = 1;
        for (Integer port : adminPorts) {
            builder.http("admin-" + index, "admin-service", requirePort(port, "admin-service-ports"),
                    "Apollo Admin Service (meta discovery only)", HTTP_PREFIX);
            index++;
        }
        return builder.build();
    }

    private static int requirePort(Integer port, String field) {
        if (port == null) {
            throw new IllegalStateException("sim.plugins.apollo-3." + field + " contains a null port");
        }
        return port;
    }

    @Override
    public PluginPresentation present(PresentationContext context) {
        List<ResolvedNode> nodes = context.runtime().nodes();
        List<ResolvedNode> configNodes = nodes.stream().filter(n -> "config-service".equals(n.role())).toList();
        List<ResolvedNode> adminNodes = nodes.stream().filter(n -> "admin-service".equals(n.role())).toList();
        if (configNodes.isEmpty()) {
            return new PluginPresentation(List.of());
        }
        String host = context.host();
        List<String> configUrls = configNodes.stream().map(n -> "http://" + host + ":" + n.port()).toList();
        List<String> adminUrls = adminNodes.stream().map(n -> "http://" + host + ":" + n.port()).toList();
        String metaCsv = String.join(",", configUrls);
        String adminCsv = String.join(",", adminUrls);
        String firstConfigKey = configNodes.get(0).key();
        String configRest = context.httpUrl(firstConfigKey, "/configs/{appId}/{cluster}/{namespace}");
        String longPoll = context.httpUrl(firstConfigKey, "/notifications/v2");

        List<EndpointView> endpoints = List.of(
                new EndpointView("apollo.meta", metaCsv),
                new EndpointView("Config Service", String.join(",", configUrls)),
                new EndpointView("Admin Service (meta only)", adminCsv),
                new EndpointView("配置读取接口", configRest),
                new EndpointView("长轮询接口", longPoll));

        List<SnippetView> snippets = List.of(
                new SnippetView("JVM 参数", "-Dapp.id=my-app -Dapollo.meta=" + metaCsv),
                new SnippetView("META-INF/app.properties", "app.id=my-app\napollo.meta=" + metaCsv),
                new SnippetView("Spring Boot application.properties",
                        "app.id=my-app\napollo.meta=" + metaCsv
                                + "\napollo.bootstrap.enabled=true\napollo.bootstrap.namespaces=application"));

        String summary = configNodes.size() + " 个 Config Service 端口、"
                + adminNodes.size() + " 个 Admin Service 端口共享同一份本地持久化配置；任一端口的 /services/config 返回全部 Config Service 地址。";
        ModeView mode = new ModeView("config-service", "Config Service", summary, endpoints, snippets);
        List<PageView> pages = List.of(new PageView("Apollo 配置管理", "/pages/apollo-3/index.html",
                "填写 appId / cluster / namespace，编辑配置并发布"));
        return new PluginPresentation(List.of(mode), pages, ApolloManagementDocs.apis(),
                ApolloManagementDocs.examples(), ApolloManagementDocs.notes(), ApolloManagementDocs.schemas());
    }
}
