package com.kafkainternalslab.storage;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;

/**
 * Sparse time index mapping timestamps to approximate offsets.
 * <p>
 * Format per entry: 8-byte timestamp + 8-byte offset = 16 bytes.
 */
public final class TimeIndex implements AutoCloseable {

    public static final int ENTRY_SIZE = Long.BYTES + Long.BYTES;

    private final Path path;
    private final FileChannel channel;
    private final List<TimeEntry> entries = new ArrayList<>();

    public TimeIndex(Path path) throws IOException {
        this.path = path;
        Path parent = path.getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }

        this.channel = FileChannel.open(
                path,
                StandardOpenOption.CREATE,
                StandardOpenOption.READ,
                StandardOpenOption.WRITE);

        load();
    }

    public synchronized void append(long timestamp, long offset) throws IOException {
        if (!entries.isEmpty()) {
            TimeEntry last = entries.get(entries.size() - 1);
            if (timestamp < last.timestamp()) {
                // Out-of-order timestamps are stored but lookup uses floor search
            }
            if (offset <= last.offset()) {
                throw new IllegalArgumentException("Offsets must be monotonically increasing");
            }
        }

        ByteBuffer buffer = ByteBuffer.allocate(ENTRY_SIZE);
        buffer.putLong(timestamp);
        buffer.putLong(offset);
        buffer.flip();
        while (buffer.hasRemaining()) {
            channel.write(buffer);
        }

        entries.add(new TimeEntry(timestamp, offset));
    }

    /**
     * Returns the approximate offset for the nearest timestamp less than or equal to the target.
     */
    public synchronized long lookupOffset(long targetTimestamp) {
        if (entries.isEmpty()) {
            return -1;
        }

        int index = binarySearchFloor(targetTimestamp);
        return entries.get(index).offset();
    }

    public synchronized List<TimeEntry> entries() {
        return List.copyOf(entries);
    }

    private int binarySearchFloor(long targetTimestamp) {
        int low = 0;
        int high = entries.size() - 1;
        int result = 0;

        while (low <= high) {
            int mid = (low + high) >>> 1;
            long timestamp = entries.get(mid).timestamp();
            if (timestamp == targetTimestamp) {
                return mid;
            } else if (timestamp < targetTimestamp) {
                result = mid;
                low = mid + 1;
            } else {
                high = mid - 1;
            }
        }
        return result;
    }

    private void load() throws IOException {
        entries.clear();
        long fileSize = channel.size();
        if (fileSize % ENTRY_SIZE != 0) {
            channel.truncate(fileSize - (fileSize % ENTRY_SIZE));
            fileSize = channel.size();
        }

        ByteBuffer buffer = ByteBuffer.allocate(ENTRY_SIZE);
        channel.position(0);
        while (channel.position() < fileSize) {
            buffer.clear();
            while (buffer.hasRemaining()) {
                int read = channel.read(buffer);
                if (read < 0) {
                    break;
                }
            }
            buffer.flip();
            long timestamp = buffer.getLong();
            long offset = buffer.getLong();
            entries.add(new TimeEntry(timestamp, offset));
        }
    }

    public void delete() throws IOException {
        close();
        Files.deleteIfExists(path);
    }

    @Override
    public void close() throws IOException {
        channel.close();
    }

    public record TimeEntry(long timestamp, long offset) {
    }
}
