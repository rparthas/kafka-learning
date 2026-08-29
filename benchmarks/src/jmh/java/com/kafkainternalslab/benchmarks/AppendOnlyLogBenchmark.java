package com.kafkainternalslab.benchmarks;

import com.kafkainternalslab.storage.AppendOnlyLog;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@Fork(1)
public class AppendOnlyLogBenchmark {

    @State(Scope.Benchmark)
    public static class LogState {
        Path tempDir;
        AppendOnlyLog log;
        byte[] payload = "benchmark-payload-0123456789".getBytes();

        @Setup(Level.Trial)
        public void setup() throws Exception {
            tempDir = Files.createTempDirectory("append-bench");
            log = new AppendOnlyLog(tempDir.resolve("bench.log"));
        }

        @TearDown(Level.Trial)
        public void tearDown() throws Exception {
            log.close();
            Files.walk(tempDir)
                    .sorted((a, b) -> b.compareTo(a))
                    .forEach(path -> {
                        try {
                            Files.deleteIfExists(path);
                        } catch (Exception ignored) {
                        }
                    });
        }
    }

    @Benchmark
    public long append(LogState state) throws Exception {
        return state.log.append(state.payload);
    }
}
