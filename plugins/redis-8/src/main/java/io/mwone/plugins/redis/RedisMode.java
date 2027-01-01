package io.mwone.plugins.redis;

import java.util.Locale;

enum RedisMode {
    STANDALONE, SENTINEL, CLUSTER;

    static RedisMode parse(String value) {
        if (value == null || value.isBlank()) {
            return STANDALONE;
        }
        try {
            return RedisMode.valueOf(value.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalStateException("sim.plugins.redis-8.mode must be standalone, sentinel or cluster, got: " + value);
        }
    }
}