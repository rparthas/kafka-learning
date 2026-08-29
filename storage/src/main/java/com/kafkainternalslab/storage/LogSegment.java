package com.kafkainternalslab.storage;

import com.kafkainternalslab.common.logging.StructuredLogger;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

/**
 * A single closed or active log segment backed by an {@link AppendOnlyLog}.
 */
public final class LogSegment implements AutoCloseable {

    private static final StructuredLogger LOG = StructuredLogger.get(LogSegment.class);

    private final long baseOffset;
    private final Path logPath;
    private final AppendOnlyLog log;
    private final OffsetIndex offsetIndex;
    private final TimeIndex timeIndex;
    private final int indexIntervalBytes;
    private long nextIndexAtBytes;
    private boolean active;
    private long createdTimestamp;

    public LogSegment(long baseOffset, Path directory, int indexIntervalBytes) throws IOException {
        this(baseOffset, directory, indexIntervalBytes, true);
    }

    LogSegment(long baseOffset, Path directory, int indexIntervalBytes, boolean active) throws IOException {
        this.baseOffset = baseOffset;
        this.indexIntervalBytes = indexIntervalBytes;
        this.active = active;
        this.createdTimestamp = System.currentTimeMillis();

        String name = String.format("%020d", baseOffset);
        this.logPath = directory.resolve(name + ".log");
        Path offsetIndexPath = directory.resolve(name + ".index");
        Path timeIndexPath = directory.resolve(name + ".timeindex");

        this.log = new AppendOnlyLog(logPath);
        this.offsetIndex = new OffsetIndex(offsetIndexPath);
        this.timeIndex = new TimeIndex(timeIndexPath);
        this.nextIndexAtBytes = indexIntervalBytes;
    }

    void activate() {
        this.active = true;
    }

    public long baseOffset() {
        return baseOffset;
    }

    public boolean isActive() {
        return active;
    }

    public void deactivate() {
        this.active = false;
        LOG.info("Segment deactivated", Map.of("baseOffset", baseOffset));
    }

    public long append(byte[] payload, long timestamp) throws IOException {
        long position = log.byteSize();
        long relativeOffset = log.append(payload);
        long absoluteOffset = baseOffset + relativeOffset;
        maybeIndex(absoluteOffset, position, timestamp);
        return absoluteOffset;
    }

    public LogRecord read(long absoluteOffset) throws IOException {
        if (absoluteOffset < baseOffset) {
            throw new IllegalArgumentException("Offset " + absoluteOffset + " before segment base " + baseOffset);
        }
        long relativeOffset = absoluteOffset - baseOffset;
        LogRecord record = log.read(relativeOffset);
        return new LogRecord(absoluteOffset, record.position(), record.payload());
    }

    public long size() {
        return log.size();
    }

    public long byteSize() {
        return log.byteSize();
    }

    public long endOffset() {
        return baseOffset + log.size();
    }

    public long createdTimestamp() {
        return createdTimestamp;
    }

    public OffsetIndex offsetIndex() {
        return offsetIndex;
    }

    public TimeIndex timeIndex() {
        return timeIndex;
    }

    public Path logPath() {
        return logPath;
    }

    public long findPosition(long absoluteOffset) throws IOException {
        if (absoluteOffset < baseOffset || absoluteOffset >= endOffset()) {
            return -1;
        }
        return offsetIndex.lookup(absoluteOffset);
    }

    private void maybeIndex(long absoluteOffset, long position, long timestamp) throws IOException {
        if (absoluteOffset == baseOffset || position >= nextIndexAtBytes) {
            offsetIndex.append(absoluteOffset, position);
            timeIndex.append(timestamp, absoluteOffset);
            nextIndexAtBytes = position + indexIntervalBytes;
        }
    }

    public void delete() throws IOException {
        close();
        Files.deleteIfExists(logPath);
        offsetIndex.delete();
        timeIndex.delete();
        LOG.info("Segment deleted", Map.of("baseOffset", baseOffset));
    }

    @Override
    public void close() throws IOException {
        log.close();
        offsetIndex.close();
        timeIndex.close();
    }
}
