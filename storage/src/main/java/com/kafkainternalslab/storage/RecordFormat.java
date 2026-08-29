package com.kafkainternalslab.storage;

import java.util.zip.CRC32;

/**
 * On-disk record format:
 * <pre>
 *   [4 bytes length][payload][4 bytes CRC32 of payload]
 * </pre>
 */
public final class RecordFormat {

    public static final int LENGTH_SIZE = Integer.BYTES;
    public static final int CHECKSUM_SIZE = Integer.BYTES;
    public static final int HEADER_SIZE = LENGTH_SIZE;

    private RecordFormat() {
    }

    public static int encodedSize(byte[] payload) {
        return LENGTH_SIZE + payload.length + CHECKSUM_SIZE;
    }

    public static int checksum(byte[] payload) {
        CRC32 crc32 = new CRC32();
        crc32.update(payload);
        return (int) crc32.getValue();
    }

    public static boolean verifyChecksum(byte[] payload, int expectedChecksum) {
        return checksum(payload) == expectedChecksum;
    }
}
