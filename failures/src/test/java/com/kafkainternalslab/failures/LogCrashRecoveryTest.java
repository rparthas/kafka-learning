package com.kafkainternalslab.failures;

import com.kafkainternalslab.storage.AppendOnlyLog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Failure-injection tests for storage recovery behavior.
 */
class LogCrashRecoveryTest {

    @TempDir
    Path tempDir;

    @Test
    void simulatesKillDuringAppend() throws Exception {
        Path logPath = tempDir.resolve("crash.log");

        try (AppendOnlyLog log = new AppendOnlyLog(logPath)) {
            log.append("survives".getBytes());
        }

        try (FileChannel channel = FileChannel.open(logPath, StandardOpenOption.WRITE)) {
            channel.position(channel.size());
            ByteBuffer crash = ByteBuffer.allocate(10);
            crash.put(new byte[]{0, 0, 0, 5, 'p', 'a', 'r'});
            crash.flip();
            channel.write(crash);
        }

        try (AppendOnlyLog recovered = new AppendOnlyLog(logPath)) {
            assertThat(recovered.size()).isEqualTo(1);
            assertThat(new String(recovered.read(0).payload())).isEqualTo("survives");
        }
    }
}
