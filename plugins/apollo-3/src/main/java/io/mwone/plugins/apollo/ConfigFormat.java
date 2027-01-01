package io.mwone.plugins.apollo;

import java.util.Locale;

/**
 * Storage format of an Apollo namespace, derived from the namespace suffix, matching Apollo's
 * convention: no suffix or {@code .properties} is a key/value properties namespace; any other
 * supported extension is a plain-text file namespace returned under the {@code content} key.
 */
public enum ConfigFormat {
    PROPERTIES("properties", "Properties (key=value)"),
    YAML("yaml", "YAML"),
    YML("yml", "YAML"),
    JSON("json", "JSON"),
    TXT("txt", "Plain text"),
    XML("xml", "XML");

    private final String extension;
    private final String displayName;

    ConfigFormat(String extension, String displayName) {
        this.extension = extension;
        this.displayName = displayName;
    }

    public String extension() {
        return extension;
    }

    public String displayName() {
        return displayName;
    }

    public boolean isProperties() {
        return this == PROPERTIES;
    }

    public static ConfigFormat fromNamespace(String canonicalNamespace) {
        String lower = canonicalNamespace.toLowerCase(Locale.ROOT);
        for (ConfigFormat format : values()) {
            if (format == PROPERTIES) {
                continue;
            }
            if (lower.endsWith("." + format.extension)) {
                return format;
            }
        }
        return PROPERTIES;
    }
}