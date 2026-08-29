package com.kafkainternalslab.storage;

/**
 * A single record with its logical offset and physical position in the log file.
 */
public record LogRecord(long offset, long position, byte[] payload) {
}
