package com.kafkainternalslab.common.config;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Lightweight configuration loader. Supports classpath properties and overrides from system properties
 * prefixed with {@code lab.}.
 */
public final class LabConfig {

    private final Map<String, String> values = new ConcurrentHashMap<>();

    public LabConfig() {
        loadDefaults();
    }

    public LabConfig(Path file) {
        this();
        if (file != null && Files.exists(file)) {
            Properties properties = new Properties();
            try (InputStream in = Files.newInputStream(file)) {
                properties.load(in);
            } catch (IOException e) {
                throw new IllegalStateException("Failed to load config from " + file, e);
            }
            properties.forEach((k, v) -> values.put(k.toString(), v.toString()));
        }
    }

    private void loadDefaults() {
        try (InputStream in = getClass().getResourceAsStream("/lab-defaults.properties")) {
            if (in != null) {
                Properties properties = new Properties();
                properties.load(in);
                properties.forEach((k, v) -> values.put(k.toString(), v.toString()));
            }
        } catch (IOException e) {
            throw new IllegalStateException("Failed to load default config", e);
        }

        System.getProperties().forEach((k, v) -> {
            String key = k.toString();
            if (key.startsWith("lab.")) {
                values.put(key.substring("lab.".length()), v.toString());
            }
        });
    }

    public String get(String key, String defaultValue) {
        return values.getOrDefault(key, defaultValue);
    }

    public int getInt(String key, int defaultValue) {
        String value = values.get(key);
        if (value == null) {
            return defaultValue;
        }
        return Integer.parseInt(value);
    }

    public long getLong(String key, long defaultValue) {
        String value = values.get(key);
        if (value == null) {
            return defaultValue;
        }
        return Long.parseLong(value);
    }

    public boolean getBoolean(String key, boolean defaultValue) {
        String value = values.get(key);
        if (value == null) {
            return defaultValue;
        }
        return Boolean.parseBoolean(value);
    }

    public void set(String key, String value) {
        values.put(key, value);
    }
}
