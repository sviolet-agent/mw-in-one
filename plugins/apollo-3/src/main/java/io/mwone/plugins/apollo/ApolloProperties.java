package io.mwone.plugins.apollo;

import java.util.ArrayList;
import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Apollo plugin configuration ({@code sim.plugins.apollo-3.*}).
 */
@ConfigurationProperties(prefix = "sim.plugins.apollo-3")
public class ApolloProperties {

    /**
     * Ports of the Apollo Config Service nodes. All of them share one config store.
     */
    private List<Integer> configServicePorts = new ArrayList<>(List.of(8080));

    /**
     * Ports of the Apollo Admin Service nodes. The simulator only exposes the meta discovery
     * endpoints ({@code /services/*}) on these ports; configuration editing happens on the index page.
     */
    private List<Integer> adminServicePorts = new ArrayList<>(List.of(8090));

    /**
     * How long a /notifications/v2 long poll waits before answering 304 (server default 60s).
     */
    private long longPollTimeoutMs = 60_000L;

    /**
     * Local directory where published configs are persisted (one {@code configs.json} file).
     * Relative paths resolve against the process working directory; blank keeps configs in memory
     * only.
     */
    private String dataDir = "data/apollo";

    public List<Integer> getConfigServicePorts() {
        return configServicePorts;
    }

    public void setConfigServicePorts(List<Integer> configServicePorts) {
        this.configServicePorts = configServicePorts == null ? new ArrayList<>() : new ArrayList<>(configServicePorts);
    }

    public List<Integer> getAdminServicePorts() {
        return adminServicePorts;
    }

    public void setAdminServicePorts(List<Integer> adminServicePorts) {
        this.adminServicePorts = adminServicePorts == null ? new ArrayList<>() : new ArrayList<>(adminServicePorts);
    }

    public long getLongPollTimeoutMs() {
        return longPollTimeoutMs;
    }

    public void setLongPollTimeoutMs(long longPollTimeoutMs) {
        this.longPollTimeoutMs = longPollTimeoutMs;
    }

    public String getDataDir() {
        return dataDir;
    }

    public void setDataDir(String dataDir) {
        this.dataDir = dataDir;
    }
}
