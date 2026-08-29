package com.kafkainternalslab.common.metrics;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.stream.Collectors;

/**
 * Simple in-process metrics registry with Prometheus-style exposition.
 */
public final class MetricsRegistry {

    private static final MetricsRegistry GLOBAL = new MetricsRegistry();

    private final Map<String, LongAdder> counters = new ConcurrentHashMap<>();
    private final Map<String, AtomicLong> gauges = new ConcurrentHashMap<>();
    private final Map<String, Histogram> histograms = new ConcurrentHashMap<>();

    public static MetricsRegistry global() {
        return GLOBAL;
    }

    public void incrementCounter(String name) {
        incrementCounter(name, 1);
    }

    public void incrementCounter(String name, long delta) {
        counters.computeIfAbsent(name, ignored -> new LongAdder()).add(delta);
    }

    public void setGauge(String name, long value) {
        gauges.computeIfAbsent(name, ignored -> new AtomicLong()).set(value);
    }

    public void recordHistogram(String name, long valueNanos) {
        histograms.computeIfAbsent(name, ignored -> new Histogram()).record(valueNanos);
    }

    public long counterValue(String name) {
        LongAdder counter = counters.get(name);
        return counter == null ? 0 : counter.sum();
    }

    public long gaugeValue(String name) {
        AtomicLong gauge = gauges.get(name);
        return gauge == null ? 0 : gauge.get();
    }

    public String scrape() {
        StringBuilder sb = new StringBuilder();
        counters.forEach((name, value) ->
                sb.append("# TYPE ").append(name).append(" counter\n")
                        .append(name).append(" ").append(value.sum()).append('\n'));
        gauges.forEach((name, value) ->
                sb.append("# TYPE ").append(name).append(" gauge\n")
                        .append(name).append(" ").append(value.get()).append('\n'));
        histograms.forEach((name, histogram) -> {
            sb.append("# TYPE ").append(name).append("_count counter\n")
                    .append(name).append("_count ").append(histogram.count()).append('\n');
            sb.append("# TYPE ").append(name).append("_sum counter\n")
                    .append(name).append("_sum ").append(histogram.sum()).append('\n');
        });
        return sb.toString();
    }

    public Map<String, Long> snapshotCounters() {
        return counters.entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue().sum()));
    }

    public void reset() {
        counters.clear();
        gauges.clear();
        histograms.clear();
    }

    private static final class Histogram {
        private final LongAdder count = new LongAdder();
        private final LongAdder sum = new LongAdder();

        void record(long value) {
            count.increment();
            sum.add(value);
        }

        long count() {
            return count.sum();
        }

        long sum() {
            return sum.sum();
        }
    }
}
