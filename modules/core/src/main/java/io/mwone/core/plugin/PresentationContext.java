package io.mwone.core.plugin;

import java.util.Objects;

/**
 * Helper for plugin presentations: turns node keys into visitor-facing addresses.
 * The host string is already normalized for URLs (IPv6 hosts are bracketed).
 */
public final class PresentationContext {

    private final String host;
    private final PluginRuntime runtime;

    public PresentationContext(String host, PluginRuntime runtime) {
        this.host = Objects.requireNonNull(host, "host");
        this.runtime = Objects.requireNonNull(runtime, "runtime");
    }

    public String host() {
        return host;
    }

    public PluginRuntime runtime() {
        return runtime;
    }

    public int port(String nodeKey) {
        return runtime.port(nodeKey);
    }

    public String hostPort(String nodeKey) {
        return host + ":" + runtime.port(nodeKey);
    }

    public String httpUrl(String nodeKey, String path) {
        String suffix = path == null ? "" : path;
        if (!suffix.isEmpty() && !suffix.startsWith("/")) {
            suffix = "/" + suffix;
        }
        return "http://" + hostPort(nodeKey) + suffix;
    }
}
