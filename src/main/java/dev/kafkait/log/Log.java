package dev.kafkait.log;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.TreeMap;

public final class Log implements AutoCloseable {

    private final Path dir;
    private final long maxSegmentSize;
    private final TreeMap<Long, Segment> segments = new TreeMap<>();   // baseOffset → segment
    private Segment active;

    public Log(Path dir, long maxSegmentSize) throws IOException{
        this.dir = dir;
        this.maxSegmentSize = maxSegmentSize;
        Files.createDirectories(dir);
        openSegment(0);
    }

    public synchronized long append(byte[] message) throws IOException {
        long recordSize = Record.HEADER_SIZE + message.length;
        boolean isFull = active.size() + recordSize > maxSegmentSize;

        if (active.size() > 0 && isFull) openSegment(active.nextOffset());
        return active.append(message);
    }

    public synchronized byte[] read(long offset) throws IOException {
        // 1. find the segment that holds this offset
        Map.Entry<Long, Segment> entry = segments.floorEntry(offset);
        // 2. if there is none, throw IndexOutOfBoundsException
        if(entry == null) throw new IndexOutOfBoundsException("No message at offset" + offset);
        // 3. ask that segment to read it
        return entry.getValue().read(offset);
    }

    private void openSegment(long baseOffset) throws IOException {
        Path file = dir.resolve(String.format("%020d.log", baseOffset));
        active = new Segment(file, baseOffset);
        segments.put(baseOffset, active);
    }

    @Override
    public synchronized void close() throws IOException {
        for (Segment segment : segments.values()) {
            segment.close();
        }
    }
}
