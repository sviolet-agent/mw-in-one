package io.mwone.core.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Global platform settings ({@code sim.*}).
 */
@ConfigurationProperties(prefix = "sim")
public class SimProperties {

    /**
     * Host name or IP advertised in generated addresses. Blank means "derive it from the
     * Host / X-Forwarded-Host / Forwarded header of the current request".
     */
    private String advertisedHost = "";

    /**
     * Added to every plugin base port (and only to plugin ports, not the index port).
     */
    private int portOffset = 0;

    public String getAdvertisedHost() {
        return advertisedHost;
    }

    public void setAdvertisedHost(String advertisedHost) {
        this.advertisedHost = advertisedHost == null ? "" : advertisedHost;
    }

    public int getPortOffset() {
        return portOffset;
    }

    public void setPortOffset(int portOffset) {
        this.portOffset = portOffset;
    }
}