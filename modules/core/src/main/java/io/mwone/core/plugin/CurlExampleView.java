package io.mwone.core.plugin;

/**
 * A copy-pasteable curl example shown in {@code /llms.txt} and the manifest.
 */
public record CurlExampleView(String title, String command) {

    public CurlExampleView {
        if (title == null || title.isBlank()) {
            throw new IllegalArgumentException("example title must not be blank");
        }
        if (command == null || command.isBlank()) {
            throw new IllegalArgumentException("example command must not be blank");
        }
    }
}