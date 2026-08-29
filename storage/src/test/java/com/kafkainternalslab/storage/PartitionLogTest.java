package com.kafkainternalslab.storage;

import com.kafkainternalslab.common.config.LabConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

class PartitionLogTest {

    @TempDir
    Path tempDir;

    @Test
    void rollsSegmentsWhenSizeExceeded() throws IOException {
        Path partitionDir = tempDir.resolve("partition-0");
        LabConfig config = new LabConfig();
        config.set("storage.segment.bytes", "64");
        config.set("storage.index.interval.bytes", "16");

        try (PartitionLog log = new PartitionLog(partitionDir, config)) {
            for (int i = 0; i < 20; i++) {
                log.append(("record-" + i).getBytes(), 1_000L + i);
            }

            assertThat(log.segments().size()).isGreaterThan(1);
            assertThat(log.size()).isEqualTo(20);

            for (int i = 0; i < 20; i++) {
                assertThat(new String(log.read(i).payload())).isEqualTo("record-" + i);
            }
        }
    }

    @Test
    void recoversAfterRestart() throws IOException {
        Path partitionDir = tempDir.resolve("partition-0");
        LabConfig config = new LabConfig();
        config.set("storage.segment.bytes", "1024");

        try (PartitionLog log = new PartitionLog(partitionDir, config)) {
            log.append("persisted".getBytes(), 42L);
        }

        try (PartitionLog recovered = new PartitionLog(partitionDir, config)) {
            assertThat(recovered.size()).isEqualTo(1);
            assertThat(new String(recovered.read(0).payload())).isEqualTo("persisted");
        }
    }

    @Test
    void findOffsetByTimestamp() throws IOException {
        Path partitionDir = tempDir.resolve("partition-0");
        LabConfig config = new LabConfig();
        config.set("storage.index.interval.bytes", "1");

        try (PartitionLog log = new PartitionLog(partitionDir, config)) {
            log.append("a".getBytes(), 100L);
            log.append("b".getBytes(), 200L);
            log.append("c".getBytes(), 300L);

            assertThat(log.findOffsetByTimestamp(250L)).isEqualTo(1);
        }
    }
}
