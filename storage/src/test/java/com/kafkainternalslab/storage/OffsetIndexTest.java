package com.kafkainternalslab.storage;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

class OffsetIndexTest {

    @TempDir
    Path tempDir;

    @Test
    void sparseLookupUsesFloorEntry() throws Exception {
        Path indexPath = tempDir.resolve("00000000000000000000.index");

        try (OffsetIndex index = new OffsetIndex(indexPath)) {
            index.append(0, 0);
            index.append(1000, 137_000);
            index.append(2000, 291_000);

            assertThat(index.lookup(500)).isEqualTo(0);
            assertThat(index.lookup(1000)).isEqualTo(137_000);
            assertThat(index.lookup(1500)).isEqualTo(137_000);
            assertThat(index.lookup(2500)).isEqualTo(291_000);
        }
    }
}
