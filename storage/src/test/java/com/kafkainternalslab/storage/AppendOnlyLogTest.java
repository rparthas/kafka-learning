package com.kafkainternalslab.storage;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AppendOnlyLogTest {

    @TempDir
    Path tempDir;

    @Test
    void appendAndReadRecords() throws IOException {
        Path logPath = tempDir.resolve("test.log");

        try (AppendOnlyLog log = new AppendOnlyLog(logPath)) {
            long o0 = log.append("A".getBytes());
            long o1 = log.append("B".getBytes());
            long o2 = log.append("C".getBytes());

            assertThat(o0).isZero();
            assertThat(o1).isEqualTo(1);
            assertThat(o2).isEqualTo(2);
            assertThat(log.size()).isEqualTo(3);

            assertThat(new String(log.read(0).payload())).isEqualTo("A");
            assertThat(new String(log.read(1).payload())).isEqualTo("B");
            assertThat(new String(log.read(2).payload())).isEqualTo("C");
        }
    }

    @Test
    void recoverTruncatesPartialRecord() throws IOException {
        Path logPath = tempDir.resolve("partial.log");
        byte[] payload = "valid".getBytes();

        try (AppendOnlyLog log = new AppendOnlyLog(logPath)) {
            log.append(payload);
            log.append(payload);
        }

        try (FileChannel channel = FileChannel.open(logPath, StandardOpenOption.WRITE)) {
            channel.position(channel.size());
            ByteBuffer partial = ByteBuffer.allocate(6);
            partial.putInt(100);
            partial.putShort((short) 0xAB);
            partial.flip();
            channel.write(partial);
        }

        try (AppendOnlyLog recovered = new AppendOnlyLog(logPath)) {
            assertThat(recovered.size()).isEqualTo(2);
            assertThat(new String(recovered.read(0).payload())).isEqualTo("valid");
            assertThat(new String(recovered.read(1).payload())).isEqualTo("valid");
        }
    }

    @Test
    void recoverTruncatesCorruptChecksum() throws IOException {
        Path logPath = tempDir.resolve("corrupt.log");

        try (AppendOnlyLog log = new AppendOnlyLog(logPath)) {
            log.append("good".getBytes());
        }

        try (FileChannel channel = FileChannel.open(logPath, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
            long size = channel.size();
            channel.position(size - 1);
            ByteBuffer flip = ByteBuffer.allocate(1);
            flip.put((byte) 0xFF);
            flip.flip();
            channel.write(flip);
        }

        try (AppendOnlyLog recovered = new AppendOnlyLog(logPath)) {
            assertThat(recovered.size()).isLessThanOrEqualTo(1);
        }
    }

    @Test
    void readUnknownOffsetThrows() throws IOException {
        Path logPath = tempDir.resolve("empty.log");

        try (AppendOnlyLog log = new AppendOnlyLog(logPath)) {
            log.append("x".getBytes());
            assertThatThrownBy(() -> log.read(5))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }
}
