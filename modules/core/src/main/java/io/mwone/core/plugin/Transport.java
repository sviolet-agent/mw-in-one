package io.mwone.core.plugin;

/**
 * Network transport a simulated node exposes.
 */
public enum Transport {
    /** Served by the shared embedded Tomcat via an additional connector. */
    HTTP,
    /** Served by a Netty server owned by the plugin (RESP, Jute, Kafka wire protocol, ...). */
    TCP
}