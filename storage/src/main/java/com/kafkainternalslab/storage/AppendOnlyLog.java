package com.kafkainternalslab.storage;

import com.kafkainternalslab.common.logging.StructuredLogger;
import com.kafkainternalslab.common.metrics.MetricsRegistry;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Single-file append-only log with logical offsets and crash-safe recovery.
 */
public final class AppendOnlyLog implements AutoCloseable {

    private static final StructuredLogger LOG = StructuredLogger.get(AppendOnlyLog.class);

    private final Path path;
    private final boolean fsyncOnAppend;
    private final MetricsRegistry metrics;
    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();

    private FileChannel channel;
    private long nextOffset;
    private long size;

    public AppendOnlyLog(Path path) throws IOException {
        this(path, false, MetricsRegistry.global());
    }

    public AppendOnlyLog(Path path, boolean fsyncOnAppend, MetricsRegistry metrics) throws IOException {
        this.path = path;
        this.fsyncOnAppend = fsyncOnAppend;
        this.metrics = metrics;

        Path parent = path.getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }

        this.channel = FileChannel.open(
                path,
                StandardOpenOption.CREATE,
                StandardOpenOption.READ,
                StandardOpenOption.WRITE);

        recover();
    }

    public long append(byte[] payload) throws IOException {
        lock.writeLock().lock();
        try {
            long start = System.nanoTime();
            long position = channel.size();
            int length = payload.length;
            int checksum = RecordFormat.checksum(payload);

            ByteBuffer buffer = ByteBuffer.allocate(RecordFormat.encodedSize(payload));
            buffer.putInt(length);
            buffer.put(payload);
            buffer.putInt(checksum);
            buffer.flip();

            while (buffer.hasRemaining()) {
                channel.write(buffer);
            }

            if (fsyncOnAppend) {
                channel.force(true);
            }

            long offset = nextOffset++;
            size += RecordFormat.encodedSize(payload);

            metrics.incrementCounter("storage.append.total");
            metrics.recordHistogram("storage.append.latency_ns", System.nanoTime() - start);

            LOG.debug("Appended record", Map.of(
                    "offset", offset,
                    "position", position,
                    "length", length));

            return offset;
        } finally {
            lock.writeLock().unlock();
        }
    }

    public LogRecord read(long offset) throws IOException {
        lock.readLock().lock();
        try {
            long start = System.nanoTime();
            long position = offsetToPosition(offset);
            if (position < 0) {
                throw new IllegalArgumentException("Unknown offset: " + offset);
            }

            ByteBuffer lengthBuffer = ByteBuffer.allocate(RecordFormat.LENGTH_SIZE);
            channel.position(position);
            readFully(channel, lengthBuffer);
            int length = lengthBuffer.getInt(0);
            if (length < 0) {
                throw new CorruptRecordException("Negative record length at offset " + offset);
            }

            ByteBuffer payloadBuffer = ByteBuffer.allocate(length);
            readFully(channel, payloadBuffer);
            byte[] payload = payloadBuffer.array();

            ByteBuffer checksumBuffer = ByteBuffer.allocate(RecordFormat.CHECKSUM_SIZE);
            readFully(channel, checksumBuffer);
            int checksum = checksumBuffer.getInt(0);

            if (!RecordFormat.verifyChecksum(payload, checksum)) {
                throw new CorruptRecordException("Checksum mismatch at offset " + offset);
            }

            metrics.recordHistogram("storage.read.latency_ns", System.nanoTime() - start);
            return new LogRecord(offset, position, payload);
        } finally {
            lock.readLock().unlock();
        }
    }

    public long size() {
        lock.readLock().lock();
        try {
            return nextOffset;
        } finally {
            lock.readLock().unlock();
        }
    }

    public long byteSize() {
        lock.readLock().lock();
        try {
            return size;
        } finally {
            lock.readLock().unlock();
        }
    }

    public Path path() {
        return path;
    }

    /**
     * Scans the log from the beginning, rebuilding offset state and truncating any partial or corrupt tail record.
     */
    public RecoveryResult recover() throws IOException {
        lock.writeLock().lock();
        try {
            long fileSize = channel.size();
            long position = 0;
            long offset = 0;
            List<Long> offsetPositions = new ArrayList<>();

            while (position < fileSize) {
                long recordStart = position;

                if (fileSize - position < RecordFormat.LENGTH_SIZE) {
                    LOG.warn("Truncating partial length header", Map.of("position", position));
                    truncate(recordStart);
                    break;
                }

                ByteBuffer lengthBuffer = ByteBuffer.allocate(RecordFormat.LENGTH_SIZE);
                channel.position(position);
                readFully(channel, lengthBuffer);
                int length = lengthBuffer.getInt(0);
                position += RecordFormat.LENGTH_SIZE;

                if (length < 0) {
                    LOG.warn("Truncating corrupt length", Map.of("position", recordStart, "length", length));
                    truncate(recordStart);
                    break;
                }

                long recordEnd = position + length + RecordFormat.CHECKSUM_SIZE;
                if (recordEnd > fileSize) {
                    LOG.warn("Truncating partial record", Map.of("position", recordStart, "expectedEnd", recordEnd));
                    truncate(recordStart);
                    break;
                }

                ByteBuffer payloadBuffer = ByteBuffer.allocate(length);
                readFully(channel, payloadBuffer);
                byte[] payload = payloadBuffer.array();
                position += length;

                ByteBuffer checksumBuffer = ByteBuffer.allocate(RecordFormat.CHECKSUM_SIZE);
                readFully(channel, checksumBuffer);
                int checksum = checksumBuffer.getInt(0);
                position += RecordFormat.CHECKSUM_SIZE;

                if (!RecordFormat.verifyChecksum(payload, checksum)) {
                    LOG.warn("Truncating corrupt checksum", Map.of("position", recordStart));
                    truncate(recordStart);
                    break;
                }

                offsetPositions.add(recordStart);
                offset++;
            }

            this.nextOffset = offset;
            this.size = channel.size();

            metrics.setGauge("storage.log.records", offset);
            metrics.setGauge("storage.log.bytes", size);

            LOG.info("Recovery complete", Map.of(
                    "records", offset,
                    "bytes", size,
                    "path", path));

            return new RecoveryResult(offset, size, List.copyOf(offsetPositions));
        } finally {
            lock.writeLock().unlock();
        }
    }

    private void truncate(long position) throws IOException {
        channel.truncate(position);
    }

    private long offsetToPosition(long offset) throws IOException {
        if (offset < 0 || offset >= nextOffset) {
            return -1;
        }

        long position = 0;
        for (long current = 0; current < offset; current++) {
            channel.position(position);
            ByteBuffer lengthBuffer = ByteBuffer.allocate(RecordFormat.LENGTH_SIZE);
            readFully(channel, lengthBuffer);
            int length = lengthBuffer.getInt(0);
            position += RecordFormat.encodedSize(new byte[length]);
        }
        return position;
    }

    private static void readFully(FileChannel channel, ByteBuffer buffer) throws IOException {
        buffer.clear();
        while (buffer.hasRemaining()) {
            int read = channel.read(buffer);
            if (read < 0) {
                throw new IOException("Unexpected end of file");
            }
        }
    }

    @Override
    public void close() throws IOException {
        lock.writeLock().lock();
        try {
            if (channel != null) {
                channel.close();
                channel = null;
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    public record RecoveryResult(long recordCount, long byteSize, List<Long> recordPositions) {
    }
}
