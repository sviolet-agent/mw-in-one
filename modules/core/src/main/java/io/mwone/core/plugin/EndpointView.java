package io.mwone.core.plugin;

/**
 * A copyable connection address / property shown on the index page.
 *
 * @param label what the value is, e.g. {@code eureka.client.service-url.defaultZone}
 * @param value ready-to-paste value, with the visitor-facing host already filled in
 */
public record EndpointView(String label, String value) {
}