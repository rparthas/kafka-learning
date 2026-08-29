package com.kafkainternalslab.storage;

/**
 * Thrown when a record fails checksum or structural validation.
 */
public class CorruptRecordException extends RuntimeException {

    public CorruptRecordException(String message) {
        super(message);
    }
}
