package io.mwone.plugins.xxljob;

import io.mwone.core.plugin.EndpointView;
import io.mwone.core.plugin.ModeView;
import io.mwone.core.plugin.PageView;
import io.mwone.core.plugin.PlanRequest;
import io.mwone.core.plugin.PluginDescriptor;
import io.mwone.core.plugin.PluginPlan;
import io.mwone.core.plugin.PluginPresentation;
import io.mwone.core.plugin.PluginRuntime;
import io.mwone.core.plugin.PresentationContext;
import io.mwone.core.plugin.ResolvedNode;
import io.mwone.core.plugin.SimPlugin;
import io.mwone.core.plugin.SnippetView;
import java.util.List;

/**
 * XXL-JOB 3.4.2 admin simulator (manual trigger only, no cron/DB/GLUE).
 */
public class XxlJobPlugin implements SimPlugin {

    private final XxlJobRegistry registry;
    private final XxlJobProperties properties;

    public XxlJobPlugin(XxlJobRegistry registry, XxlJobProperties properties) {
        this.registry = registry;
        this.properties = properties;
    }

    @Override
    public PluginDescriptor descriptor() {
        return new PluginDescriptor(
                "xxl-job-3",
                "XXL-JOB 调度中心",
                "XXL-JOB 3.4.2 line / xxl-job-core 3.4.2",
                "In-memory XXL-JOB Admin simulator for manual triggering: executor registration and "
                        + "heartbeats, TriggerRequest dispatch to executor /run, callback handling, "
                        + "trigger records and a management page. No cron, database, GLUE or routing strategies.",
                List.of(
                        "Executor registry: POST /api/registry (EXECUTOR group, XXL-JOB-ACCESS-TOKEN check), "
                                + "/api/registryRemove, liveness by lastRegistryTime (default 90s; expired entries "
                                + "stay queryable via includeExpired=true and removable on the index port)",
                        "Execution callback: POST /api/callback with batched CallbackRequest list "
                                + "(handleCode 200 success / 500 fail / 502 timeout)",
                        "Manual trigger: POST /api/xxl-job/trigger sends a 3.4.2 TriggerRequest to the first "
                                + "alive executor /run (or to an explicit executorAddress) and waits for the callback "
                                + "up to waitMs (0..10000, default 3000)",
                        "Trigger records in memory (newest first, bounded by max-records), queryable by list and id, "
                                + "including late callbacks after a wait timeout",
                        "Management page at /pages/xxl-job-3/index.html; management APIs only on the index port",
                        "AI/CLI management API on the index port: executors (including includeExpired and removal "
                                + "by address), trigger (jobHandler alias executorHandler, optional jobId and "
                                + "executorAddress), record list/detail, status filtering and record cleanup; "
                                + "legacy /api/xxl-job/** prefix kept as an alias of /api/plugins/xxl-job-3/**"),
                List.of(
                        "Cron/scheduled dispatch, job info/group management, MySQL persistence, execution log storage",
                        "GLUE modes (online source compile), routing strategy variants (first alive executor only), "
                                + "block strategy variants (always SERIAL_EXECUTION), sharding/broadcast, child jobs, fail alarms",
                        "Admin open APIs other than registry/registryRemove/callback, executor kill/idleBeat/log calls, "
                                + "login/SSO, TLS"),
                List.of(
                        "Executors and trigger records live in memory only; restart loses them",
                        "Records are capped (default 200) and evicted oldest-first; callbacks for evicted records are ignored",
                        "Admin data port serves only /api/registry, /api/registryRemove and /api/callback; "
                                + "management API and pages are served only by the index port",
                        "Access token is a plain shared-string check; an empty token disables the check; HTTP only",
                        "If no callback arrives within waitMs the record becomes TIMEOUT; a later callback still "
                                + "updates it. waitMs=0 returns immediately (RUNNING if accepted)",
                        "Expired executors are excluded from triggers and the default list but are kept in memory "
                                + "until removed explicitly or restart"),
                30);
    }

    @Override
    public PluginPlan plan(PlanRequest request) {
        int port = properties.getPort();
        if (port < 1 || port > 65535) {
            throw new IllegalStateException("sim.plugins.xxl-job-3.port is invalid: " + port);
        }
        return PluginPlan.builder()
                .http("admin", "admin", port, "XXL-JOB Admin (manual trigger)",
                        "/api/registry", "/api/registryRemove", "/api/callback")
                .build();
    }

    @Override
    public PluginPresentation present(PresentationContext context) {
        ResolvedNode admin = context.runtime().nodes().stream()
                .filter(n -> "admin".equals(n.role()))
                .findFirst()
                .orElse(null);
        if (admin == null) {
            return new PluginPresentation(List.of());
        }
        String base = "http://" + context.host() + ":" + admin.port();
        String token = properties.getAccessToken() == null ? "" : properties.getAccessToken();

        List<EndpointView> endpoints = List.of(
                new EndpointView("xxl.job.admin.addresses", base),
                new EndpointView("执行器注册接口（数据面）", base + "/api/registry"),
                new EndpointView("执行器移除接口（数据面）", base + "/api/registryRemove"),
                new EndpointView("执行结果回调接口（数据面）", base + "/api/callback"));

        String executorProperties = "xxl.job.admin.addresses=" + base + "\n"
                + "xxl.job.admin.accessToken=" + token + "\n"
                + "xxl.job.admin.timeout=3\n"
                + "xxl.job.executor.enabled=true\n"
                + "xxl.job.executor.appname=my-executor\n"
                + "# 单机调试可填 127.0.0.1；跨机部署填写本机对调度中心可达的 IP 或直接设置 address\n"
                + "xxl.job.executor.ip=\n"
                + "# xxl.job.executor.address=http://192.168.1.100:9999/\n"
                + "xxl.job.executor.port=9999\n"
                + "xxl.job.executor.logpath=./logs/xxl-job\n"
                + "xxl.job.executor.logretentiondays=7";
        String triggerSnippet = "POST /api/plugins/xxl-job-3/trigger (索引端口；/api/xxl-job/trigger 为兼容别名)\n"
                + "Content-Type: application/json\n\n"
                + "{\n"
                + "  \"appName\": \"my-executor\",\n"
                + "  \"jobHandler\": \"demoJobHandler\",\n"
                + "  \"executorParams\": \"hello\",\n"
                + "  \"jobId\": 123456789,\n"
                + "  \"executorAddress\": \"http://192.168.1.100:9999/\",\n"
                + "  \"waitMs\": 3000\n"
                + "}";
        List<SnippetView> snippets = List.of(
                new SnippetView("执行器配置（application.properties）", executorProperties),
                new SnippetView("手动触发请求（索引端口）", triggerSnippet));

        String summary = "1 个 Admin 数据面端口只提供注册/移除/回调接口；手动触发由索引端口管理 API 或管理页面发起；"
                + "执行器与触发记录仅保存在内存中，重启即丢失。";
        ModeView mode = new ModeView("admin", "XXL-JOB Admin（手动触发）", summary, endpoints, snippets);
        List<PageView> pages = List.of(new PageView("XXL-JOB 调度中心", "/pages/xxl-job-3/index.html",
                "查看已注册执行器、手动触发 JobHandler 并轮询触发记录与回调结果"));
        return new PluginPresentation(List.of(mode), pages, XxlJobManagementDocs.apis(),
                XxlJobManagementDocs.examples(), XxlJobManagementDocs.notes(base),
                XxlJobManagementDocs.schemas());
    }
}
