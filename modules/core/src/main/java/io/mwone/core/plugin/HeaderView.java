package io.mwone.core.plugin;

/**
 * A request header required by a management API, shown together with its example value.
 */
public record HeaderView(String name, String value) {

    public HeaderView {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("header name must not be blank");
        }
        value = value == null ? "" : value;
    }
}