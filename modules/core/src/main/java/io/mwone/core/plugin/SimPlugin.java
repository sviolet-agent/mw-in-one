package io.mwone.core.plugin;

/**
 * Contract implemented by every middleware plugin (as a Spring bean contributed by the
 * plugin's auto-configuration).
 *
 * <p>Lifecycle: {@link #plan(PlanRequest)} is called once before the web server starts,
 * then the core preflights and binds ports, then {@link #start(PluginRuntime)} is called
 * once the application is ready. {@link #stop()} runs on context shutdown.
 */
public interface SimPlugin {

    /** Static description used by the index page and the AI manifest. */
    PluginDescriptor descriptor();

    /** Declares the nodes (and their base ports) this plugin wants to listen on. */
    PluginPlan plan(PlanRequest request);

    /**
     * Starts raw resources (e.g. Netty listeners). HTTP plugins usually keep this empty:
     * their controllers are served by the shared embedded Tomcat automatically.
     */
    default void start(PluginRuntime runtime) throws Exception {
    }

    /** Releases resources acquired in {@link #start(PluginRuntime)}. */
    default void stop() {
    }

    /** Dynamic addresses and management pages for the current visitor-facing host. */
    PluginPresentation present(PresentationContext context);
}