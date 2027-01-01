package io.mwone.core.web;

import io.mwone.core.config.SimProperties;
import jakarta.servlet.http.HttpServletRequest;

/**
 * Computes the visitor-facing host used in generated addresses.
 *
 * <p>Precedence: {@code sim.advertised-host} (forced) &gt; {@code Forwarded: host=...} &gt;
 * {@code X-Forwarded-Host} &gt; {@code Host} &gt; {@code localhost}. The host is returned in
 * URL-ready form: IPv6 literals are bracketed and the port is stripped.
 */
public final class AddressResolver {

    private AddressResolver() {
    }

    public static String resolveHost(HttpServletRequest request, SimProperties properties) {
        String advertised = properties.getAdvertisedHost();
        if (advertised != null && !advertised.isBlank()) {
            return normalizeHost(advertised);
        }
        String forwarded = request.getHeader("Forwarded");
        if (forwarded != null && !forwarded.isBlank()) {
            String first = forwarded.split(",", 2)[0];
            for (String part : first.split(";")) {
                String trimmed = part.trim();
                if (trimmed.regionMatches(true, 0, "host=", 0, 5)) {
                    String host = stripQuotes(trimmed.substring(5).trim());
                    if (!host.isEmpty()) {
                        return normalizeHost(host);
                    }
                }
            }
        }
        String forwardedHost = request.getHeader("X-Forwarded-Host");
        if (forwardedHost != null && !forwardedHost.isBlank()) {
            String first = forwardedHost.split(",", 2)[0].trim();
            if (!first.isEmpty()) {
                return normalizeHost(first);
            }
        }
        String hostHeader = request.getHeader("Host");
        if (hostHeader != null && !hostHeader.isBlank()) {
            return normalizeHost(hostHeader.trim());
        }
        return "localhost";
    }

    /**
     * Normalizes user input or a request header into a URL-ready host (port and path stripped,
     * IPv6 bracketed). Returns {@code localhost} for blank or unusable input.
     */
    public static String normalizeHost(String raw) {
        if (raw == null) {
            return "localhost";
        }
        String host = raw.trim();
        int scheme = host.indexOf("://");
        if (scheme >= 0) {
            host = host.substring(scheme + 3);
        }
        int slash = host.indexOf('/');
        if (slash >= 0) {
            host = host.substring(0, slash);
        }
        host = stripPort(host);
        if (host.isEmpty()) {
            return "localhost";
        }
        if (host.startsWith("[")) {
            return host.endsWith("]") ? host : host + "]";
        }
        if (host.indexOf(':') >= 0) {
            // Bare IPv6 literal
            return "[" + host + "]";
        }
        if (!host.matches("[A-Za-z0-9._-]+")) {
            return "localhost";
        }
        return host;
    }

    private static String stripPort(String host) {
        String value = host.trim();
        if (value.startsWith("[")) {
            int end = value.indexOf(']');
            return end > 0 ? value.substring(0, end + 1) : value;
        }
        int firstColon = value.indexOf(':');
        int lastColon = value.lastIndexOf(':');
        if (firstColon > 0 && firstColon == lastColon) {
            return value.substring(0, firstColon);
        }
        return value;
    }

    private static String stripQuotes(String value) {
        if (value.length() >= 2 && value.startsWith("\"") && value.endsWith("\"")) {
            return value.substring(1, value.length() - 1);
        }
        return value;
    }
}