package com.kafkainternalslab.storage;

import com.kafkainternalslab.common.config.LabConfig;
import com.kafkainternalslab.common.logging.StructuredLogger;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.stream.Stream;

/**
 * Partition log composed of multiple segments with rolling and deletion support.
 */
public final class PartitionLog implements AutoCloseable {

    private static final StructuredLogger LOG = StructuredLogger.get(PartitionLog.class);

    private final Path directory;
    private final long segmentBytes;
    private final int indexIntervalBytes;
    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();

    private final List<LogSegment> segments = new ArrayList<>();
    private LogSegment activeSegment;

    public PartitionLog(Path directory) throws IOException {
        this(directory, new LabConfig());
    }

    public PartitionLog(Path directory, LabConfig config) throws IOException {
        this.directory = directory;
        this.segmentBytes = config.getLong("storage.segment.bytes", 1_048_576L);
        this.indexIntervalBytes = config.getInt("storage.index.interval.bytes", 4096);

        Files.createDirectories(directory);
        recover();
    }

    public long append(byte[] payload) throws IOException {
        return append(payload, System.currentTimeMillis());
    }

    public long append(byte[] payload, long timestamp) throws IOException {
        lock.writeLock().lock();
        try {
            maybeRoll();
            return activeSegment.append(payload, timestamp);
        } finally {
            lock.writeLock().unlock();
        }
    }

    public LogRecord read(long offset) throws IOException {
        lock.readLock().lock();
        try {
            LogSegment segment = findSegmentForOffset(offset)
                    .orElseThrow(() -> new IllegalArgumentException("Unknown offset: " + offset));
            return segment.read(offset);
        } finally {
            lock.readLock().unlock();
        }
    }

    public long size() {
        lock.readLock().lock();
        try {
            if (segments.isEmpty()) {
                return 0;
            }
            return segments.get(segments.size() - 1).endOffset();
        } finally {
            lock.readLock().unlock();
        }
    }

    public List<LogSegment> segments() {
        lock.readLock().lock();
        try {
            return List.copyOf(segments);
        } finally {
            lock.readLock().unlock();
        }
    }

    public void deleteSegmentsBefore(long offset) throws IOException {
        lock.writeLock().lock();
        try {
            List<LogSegment> toDelete = segments.stream()
                    .filter(s -> s.endOffset() <= offset)
                    .toList();

            for (LogSegment segment : toDelete) {
                segment.delete();
                segments.remove(segment);
            }

            LOG.info("Deleted old segments", Map.of("beforeOffset", offset, "count", toDelete.size()));
        } finally {
            lock.writeLock().unlock();
        }
    }

    public long findOffsetByTimestamp(long timestamp) throws IOException {
        lock.readLock().lock();
        try {
            for (LogSegment segment : segments) {
                long offset = segment.timeIndex().lookupOffset(timestamp);
                if (offset >= 0) {
                    return offset;
                }
            }
            return -1;
        } finally {
            lock.readLock().unlock();
        }
    }

    private void maybeRoll() throws IOException {
        if (activeSegment == null) {
            roll(0);
            return;
        }

        if (activeSegment.byteSize() >= segmentBytes) {
            long nextBase = activeSegment.endOffset();
            activeSegment.deactivate();
            roll(nextBase);
        }
    }

    private void roll(long baseOffset) throws IOException {
        activeSegment = new LogSegment(baseOffset, directory, indexIntervalBytes);
        segments.add(activeSegment);
        LOG.info("Rolled segment", Map.of("baseOffset", baseOffset));
    }

    private Optional<LogSegment> findSegmentForOffset(long offset) {
        for (int i = segments.size() - 1; i >= 0; i--) {
            LogSegment segment = segments.get(i);
            if (offset >= segment.baseOffset() && offset < segment.endOffset()) {
                return Optional.of(segment);
            }
        }
        return Optional.empty();
    }

    private void recover() throws IOException {
        lock.writeLock().lock();
        try {
            segments.clear();

            try (Stream<Path> files = Files.list(directory)) {
                files.filter(p -> p.toString().endsWith(".log"))
                        .map(p -> Long.parseLong(p.getFileName().toString().replace(".log", "")))
                        .sorted()
                        .forEach(baseOffset -> {
                            try {
                                LogSegment segment = new LogSegment(baseOffset, directory, indexIntervalBytes, false);
                                segments.add(segment);
                            } catch (IOException e) {
                                throw new IllegalStateException("Failed to recover segment at " + baseOffset, e);
                            }
                        });
            }

            if (segments.isEmpty()) {
                roll(0);
            } else {
                segments.sort(Comparator.comparingLong(LogSegment::baseOffset));
                LogSegment last = segments.get(segments.size() - 1);
                if (last.byteSize() < segmentBytes) {
                    last.activate();
                    activeSegment = last;
                } else {
                    last.deactivate();
                    roll(last.endOffset());
                }
            }

            LOG.info("Partition log recovered", Map.of(
                    "directory", directory,
                    "segments", segments.size(),
                    "endOffset", size()));
        } finally {
            lock.writeLock().unlock();
        }
    }

    public Path directory() {
        return directory;
    }

    @Override
    public void close() throws IOException {
        lock.writeLock().lock();
        try {
            for (LogSegment segment : segments) {
                segment.close();
            }
            segments.clear();
            activeSegment = null;
        } finally {
            lock.writeLock().unlock();
        }
    }
}
