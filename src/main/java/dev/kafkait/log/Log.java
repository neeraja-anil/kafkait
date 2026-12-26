package dev.kafkait.log;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Stream;

public final class Log implements AutoCloseable {

    private final Path dir;
    private final long maxSegmentSize;
    private final boolean syncEveryWrite;
    private final TreeMap<Long, Segment> segments = new TreeMap<>();   // baseOffset → segment
    private Segment active;

    public Log(Path dir, long maxSegmentSize, boolean syncEveryWrite) throws IOException{
        this.dir = dir;
        this.maxSegmentSize = maxSegmentSize;
        this.syncEveryWrite = syncEveryWrite;
        Files.createDirectories(dir);

        try {
            loadSegments();
        } catch (IOException ioe) {
            close();
            throw ioe;
        }
    }

    public synchronized long append(byte[] message) throws IOException {
        long recordSize = Record.HEADER_SIZE + message.length;
        boolean isFull = active.size() + recordSize > maxSegmentSize;

        if (active.size() > 0 && isFull) {
            active.saveIndex();
            openSegment(active.nextOffset());
        }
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
        active = new Segment(file, baseOffset, syncEveryWrite);
        segments.put(baseOffset, active);
    }

    private void loadSegments() throws IOException {
        List<Path> files;
        try (Stream<Path> paths = Files.list(dir)) {
            files = paths
                    .filter(path -> path.getFileName().toString().endsWith(".log"))
                    .sorted()
                    .toList();
        }

        for (Path file : files) {
            String name = file.getFileName().toString();
            long baseOffset = Long.parseLong(name.replace(".log", ""));

            // each file must continue exactly where the previous one ended
            if (active != null && baseOffset != active.nextOffset()) {
                throw new IOException("Missing messages before offset " + baseOffset);
            }
            openSegment(baseOffset);
        }

        if (active == null) openSegment(0);   // empty folder, so a new log
    }

    @Override
    public synchronized void close() throws IOException {
        for (Segment segment : segments.values()) {
            segment.close();
        }
    }
}
