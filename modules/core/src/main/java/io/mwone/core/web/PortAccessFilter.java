package io.mwone.core.web;

import io.mwone.core.plugin.PluginRegistry;
import io.mwone.core.plugin.ResolvedNode;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Set;
import java.util.stream.Collectors;
import org.springframework.web.filter.OncePerRequestFilter;

/**
 * Restricts each middleware HTTP connector to its own protocol routes. Management APIs
 * therefore only exist on the index port; data-plane ports answer 404 for anything else.
 */
public class PortAccessFilter extends OncePerRequestFilter {

    private final PluginRegistry registry;

    public PortAccessFilter(PluginRegistry registry) {
        this.registry = registry;
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        ResolvedNode owner = registry.httpNodeForPort(request.getLocalPort());
        if (owner == null || isAllowed(request.getRequestURI(), owner.httpPathPrefixes())) {
            chain.doFilter(request, response);
            return;
        }
        response.setStatus(HttpServletResponse.SC_NOT_FOUND);
        response.setContentType("application/json");
        response.setCharacterEncoding(StandardCharsets.UTF_8.name());
        String prefixes = owner.httpPathPrefixes().stream().sorted().collect(Collectors.joining(", "));
        response.getWriter().write("{\"error\":\"not_found\",\"message\":\"Port " + owner.port() + " only serves "
                + owner.pluginId() + " routes (" + prefixes + "). Use the index server for management APIs.\"}");
    }

    private static boolean isAllowed(String path, Set<String> prefixes) {
        for (String prefix : prefixes) {
            if (path.equals(prefix) || path.startsWith(prefix.endsWith("/") ? prefix : prefix + "/")) {
                return true;
            }
        }
        return false;
    }
}