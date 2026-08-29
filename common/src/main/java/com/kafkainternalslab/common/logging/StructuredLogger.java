package com.kafkainternalslab.common.logging;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Structured logging helper that maps key-value fields into SLF4J MDC for the duration of a log call.
 */
public final class StructuredLogger {

    private final Logger delegate;

    private StructuredLogger(Logger delegate) {
        this.delegate = delegate;
    }

    public static StructuredLogger get(Class<?> type) {
        return new StructuredLogger(LoggerFactory.getLogger(type));
    }

    public void info(String message, Map<String, ?> fields) {
        withFields(fields, () -> delegate.info(message));
    }

    public void warn(String message, Map<String, ?> fields) {
        withFields(fields, () -> delegate.warn(message));
    }

    public void error(String message, Map<String, ?> fields, Throwable throwable) {
        withFields(fields, () -> delegate.error(message, throwable));
    }

    public void debug(String message, Map<String, ?> fields) {
        withFields(fields, () -> delegate.debug(message));
    }

    public static Map<String, Object> fields(Object... keyValues) {
        if (keyValues.length % 2 != 0) {
            throw new IllegalArgumentException("fields() requires an even number of arguments");
        }
        Map<String, Object> map = new LinkedHashMap<>();
        for (int i = 0; i < keyValues.length; i += 2) {
            map.put(Objects.toString(keyValues[i]), keyValues[i + 1]);
        }
        return map;
    }

    private void withFields(Map<String, ?> fields, Runnable action) {
        Map<String, String> previous = MDC.getCopyOfContextMap();
        try {
            if (fields != null) {
                fields.forEach((k, v) -> MDC.put(k, Objects.toString(v)));
            }
            action.run();
        } finally {
            MDC.clear();
            if (previous != null) {
                previous.forEach(MDC::put);
            }
        }
    }
}
