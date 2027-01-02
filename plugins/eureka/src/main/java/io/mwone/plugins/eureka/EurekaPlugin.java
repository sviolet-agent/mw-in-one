package io.mwone.plugins.eureka;

import io.mwone.core.plugin.EndpointView;
import io.mwone.core.plugin.ModeView;
import io.mwone.core.plugin.PageView;
import io.mwone.core.plugin.PlanRequest;
import io.mwone.core.plugin.PluginDescriptor;
import io.mwone.core.plugin.PluginPlan;
import io.mwone.core.plugin.PluginPresentation;
import io.mwone.core.plugin.PluginRuntime;
import io.mwone.core.plugin.PresentationContext;
import io.mwone.core.plugin.SimPlugin;
import io.mwone.core.plugin.SnippetView;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Eureka registry plugin (eureka-server 2.0.6 protocol / eureka-client 2.0.6).
 */
public class EurekaPlugin implements SimPlugin {

    private static final Logger log = LoggerFactory.getLogger(EurekaPlugin.class);

    private final EurekaRegistry registry;
    private final EurekaProperties properties;
    private ScheduledExecutorService evictor;

    public EurekaPlugin(EurekaRegistry registry, EurekaProperties properties) {
        this.registry = registry;
        this.properties = properties;
    }

    @Override
    public PluginDescriptor descriptor() {
        return new PluginDescriptor(
                "eureka",
                "Eureka Registry",
                "Eureka Server 2.0.6 line / eureka-client 2.0.6",
                "In-memory Eureka Server with the client-facing REST API: registration, lease renewal, full/delta "
                        + "fetch, status overrides and metadata updates. Multiple ports share one registry.",
                List.of(
                        "REST API under /eureka: register, renew, cancel, status override, metadata update",
                        "Queries: full registry, delta queue, per-application, per-instance, /instances/{id}, /vips and /svips",
                        "JSON (EurekaJacksonCodec layout) and XML (XStream layout) responses; JSON and XML registration bodies",
                        "Delta queue with ADDED/MODIFIED/DELETED and client-compatible reconcile hashcode",
                        "Fixed-duration lease expiry (default 90s); multiple ports share one in-memory registry",
                        "AI/CLI management API on the index port: list instances, delete one instance and reset "
                                + "the whole registry"),
                List.of(
                        "Self-preservation, peer replication, multi-region/AZ, ASG/DNS metadata, remote regions",
                        "Eureka dashboard, compact/mini payload variants (X-Eureka-Accept is ignored), authentication/TLS",
                        "Server administration APIs outside the client-facing REST subset"),
                List.of(
                        "Registry lives in memory only; restart loses all registrations",
                        "Lease expiry is a fixed timer without self-preservation; eviction runs on a periodic sweep",
                        "Multiple ports are address-level only (no peer sync)",
                        "Instance ids containing '/' are not supported in URL paths"),
                20);
    }

    @Override
    public PluginPlan plan(PlanRequest request) {
        List<Integer> ports = properties.getPorts();
        if (ports == null || ports.isEmpty()) {
            throw new IllegalStateException("sim.plugins.eureka.ports must contain at least one port");
        }
        PluginPlan.Builder builder = PluginPlan.builder();
        int index = 1;
        for (Integer port : ports) {
            if (port == null) {
                throw new IllegalStateException("sim.plugins.eureka.ports contains a null port");
            }
            builder.http("server-" + index, "server", port, "Eureka Server", "/eureka");
            index++;
        }
        return builder.build();
    }

    @Override
    public void start(PluginRuntime runtime) {
        long interval = Math.max(50L, properties.getEvictionIntervalMs());
        evictor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread thread = new Thread(r, "eureka-lease-evictor");
            thread.setDaemon(true);
            return thread;
        });
        evictor.scheduleWithFixedDelay(() -> {
            try {
                int evicted = registry.evictExpired();
                if (evicted > 0) {
                    log.debug("Lease sweep evicted {} instance(s)", evicted);
                }
            } catch (RuntimeException e) {
                log.warn("Lease sweep failed: {}", e.toString());
            }
        }, interval, interval, TimeUnit.MILLISECONDS);
    }

    @Override
    public void stop() {
        if (evictor != null) {
            evictor.shutdownNow();
            evictor = null;
        }
    }

    @Override
    public PluginPresentation present(PresentationContext context) {
        List<String> urls = context.runtime().nodes().stream()
                .filter(n -> "server".equals(n.role()))
                .map(n -> "http://" + context.host() + ":" + n.port() + "/eureka/")
                .toList();
        if (urls.isEmpty()) {
            return new PluginPresentation(List.of());
        }
        String defaultZone = String.join(",", urls);
        String first = urls.get(0);
        List<EndpointView> endpoints = List.of(
                new EndpointView("eureka.client.service-url.defaultZone", defaultZone),
                new EndpointView("Eureka REST base", first),
                new EndpointView("Full registry", first + "apps/"),
                new EndpointView("Delta registry", first + "apps/delta"));

        String yaml = "spring:\n  application:\n    name: my-service\neureka:\n  client:\n    service-url:\n      defaultZone: "
                + defaultZone;
        String propertiesSnippet = "spring.application.name=my-service\neureka.client.service-url.defaultZone="
                + defaultZone;
        List<SnippetView> snippets = List.of(
                new SnippetView("Spring Cloud Netflix (application.yml)", yaml),
                new SnippetView("Spring Cloud Netflix (application.properties)", propertiesSnippet));

        String summary = urls.size() + " 个 Eureka Server 端口共享同一份内存注册表与增量队列；"
                + "客户端默认 30 秒续约、30 秒拉取，租约到期按固定时长自动剔除。";
        ModeView mode = new ModeView("registry", "Eureka Server", summary, endpoints, snippets);
        List<PageView> pages = List.of(new PageView("Eureka 实例列表", "/pages/eureka/index.html",
                "查看当前注册的实例、状态与最近续约时间"));
        return new PluginPresentation(List.of(mode), pages, EurekaManagementDocs.apis(),
                EurekaManagementDocs.examples(), EurekaManagementDocs.notes(), EurekaManagementDocs.schemas());
    }
}
