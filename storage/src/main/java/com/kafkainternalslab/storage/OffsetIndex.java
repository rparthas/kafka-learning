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
 * Sparse offset index mapping logical offsets to physical byte positions within a segment.
 * <p>
 * Format per entry: 8-byte offset + 4-byte position = 12 bytes.
 */
public final class OffsetIndex implements AutoCloseable {

    public static final int ENTRY_SIZE = Long.BYTES + Integer.BYTES;

    private final Path path;
    private final FileChannel channel;
    private final List<IndexEntry> entries = new ArrayList<>();

    public OffsetIndex(Path path) throws IOException {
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

    public synchronized void append(long offset, long position) throws IOException {
        if (!entries.isEmpty()) {
            IndexEntry last = entries.get(entries.size() - 1);
            if (offset <= last.offset()) {
                throw new IllegalArgumentException("Offsets must be monotonically increasing");
            }
            if (position <= last.position()) {
                throw new IllegalArgumentException("Positions must be monotonically increasing");
            }
        }

        ByteBuffer buffer = ByteBuffer.allocate(ENTRY_SIZE);
        buffer.putLong(offset);
        buffer.putInt((int) position);
        buffer.flip();
        while (buffer.hasRemaining()) {
            channel.write(buffer);
        }

        entries.add(new IndexEntry(offset, position));
    }

    /**
     * Returns the physical position for the nearest indexed offset less than or equal to {@code targetOffset}.
     */
    public synchronized long lookup(long targetOffset) {
        if (entries.isEmpty()) {
            return -1;
        }

        int index = binarySearchFloor(targetOffset);
        return entries.get(index).position();
    }

    public synchronized List<IndexEntry> entries() {
        return List.copyOf(entries);
    }

    public synchronized int size() {
        return entries.size();
    }

    private int binarySearchFloor(long targetOffset) {
        int low = 0;
        int high = entries.size() - 1;
        int result = 0;

        while (low <= high) {
            int mid = (low + high) >>> 1;
            long offset = entries.get(mid).offset();
            if (offset == targetOffset) {
                return mid;
            } else if (offset < targetOffset) {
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
            long offset = buffer.getLong();
            int position = buffer.getInt();
            entries.add(new IndexEntry(offset, position));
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

    public record IndexEntry(long offset, long position) {
    }
}
