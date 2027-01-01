package io.mwone.core.web;

import io.mwone.core.config.SimProperties;
import io.mwone.core.plugin.EndpointView;
import io.mwone.core.plugin.ModeView;
import io.mwone.core.plugin.PageView;
import io.mwone.core.plugin.PluginDescriptor;
import io.mwone.core.plugin.PluginPresentation;
import io.mwone.core.plugin.PluginRegistry;
import io.mwone.core.plugin.ResolvedNode;
import io.mwone.core.plugin.SnippetView;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Builds the index page JSON, the AI manifest JSON and the plain-text {@code /llms.txt}.
 * Every address is generated from the host of the current request, so the same page works
 * through localhost, a LAN IP or a reverse proxy.
 */
public class InfoService {

    public static final String NOTICE =
            "Local development simulator, NOT a production middleware. Data lives in memory and is lost on restart; "
                    + "clusters are address-level only (nodes share one state, no replication, no failover).";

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
        root.put("plugins", pluginViews(host));
        return root;
    }

    public Map<String, Object> manifest(String host, int indexPort) {
        Map<String, Object> root = new LinkedHashMap<>();
        root.put("name", "mw-in-one");
        root.put("version", version());
        root.put("description", "Single-process local middleware simulator for development: "
                + "one JAR exposing Redis, Apache Apollo config service and Eureka registry on multiple ports.");
        root.put("notice", NOTICE);
        root.put("index", httpUrl(host, indexPort, "/"));
        root.put("llmsTxt", httpUrl(host, indexPort, "/llms.txt"));
        root.put("usage", "Prefer these endpoints for local development. Unsupported operations return standard "
                + "protocol errors; fall back to a real middleware if you need production features.");
        root.put("plugins", pluginViews(host));
        return root;
    }

    public String llmsText(String host, int indexPort) {
        StringBuilder sb = new StringBuilder(4096);
        String index = httpUrl(host, indexPort, "/");
        sb.append("# mw-in-one ").append(version()).append(" - local middleware simulator\n\n");
        sb.append("> ").append(NOTICE).append("\n");
        sb.append("> Index: ").append(index).append('\n');
        sb.append("> JSON manifest: ").append(httpUrl(host, indexPort, "/api/manifest")).append("\n\n");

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
            for (PageView page : presentation.pages()) {
                sb.append("Manage: ").append(httpUrl(host, indexPort, page.path())).append(" (").append(page.title())
                        .append(")\n");
            }
            sb.append('\n');
        }
        return sb.toString();
    }

    public List<Map<String, Object>> pluginViews(String host) {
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

    public static String httpUrl(String host, int port, String path) {
        String suffix = path == null || path.isEmpty() ? "/" : path;
        if (!suffix.startsWith("/")) {
            suffix = "/" + suffix;
        }
        return "http://" + host + ":" + port + suffix;
    }
}