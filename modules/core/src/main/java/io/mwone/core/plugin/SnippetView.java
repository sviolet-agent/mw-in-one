package io.mwone.core.plugin;

/**
 * A ready-to-paste configuration fragment for a common framework.
 *
 * @param title short description, e.g. {@code Spring Boot (application.yml)}
 * @param content multi-line configuration text
 */
public record SnippetView(String title, String content) {
}