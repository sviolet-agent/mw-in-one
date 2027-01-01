package io.mwone.core.plugin;

/**
 * A management page contributed by a plugin and mounted under the index server.
 *
 * @param title link text
 * @param path absolute path on the index server, e.g. {@code /pages/apollo-3/}
 * @param description short description
 */
public record PageView(String title, String path, String description) {
}