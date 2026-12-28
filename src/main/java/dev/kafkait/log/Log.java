package dev.kafkait.log;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static dev.kafkait.log.Record.MAX_MESSAGE_SIZE;

public final class Log implements AutoCloseable {

    private final Path dir;
    private final long maxSegmentSize;
    private final FileChannel lock;                                    // held while this log is open
    private final long syncEveryMs;                                    // 0 = sync on every write
    private final ScheduledExecutorService syncTimer;                  // null when syncing every write
    private IOException syncError;                                     // set if a timed sync ever fails
    private final TreeMap<Long, Segment> segments = new TreeMap<>();   // baseOffset → segment
    private Segment active;

    public Log(Path dir, long maxSegmentSize, long syncEveryMs) throws IOException{
        this.dir = dir;
        this.maxSegmentSize = maxSegmentSize;
        if (syncEveryMs < 0) throw new IllegalArgumentException("syncEveryMs must be 0 or more: " + syncEveryMs);
        this.syncEveryMs = syncEveryMs;
        Files.createDirectories(dir);
        lock = lockFolder();

        try {
            loadSegments();
        } catch (IOException ioe) {
            close();
            throw ioe;
        }
        syncTimer = syncEveryMs == 0 ? null : startSyncTimer();
    }

    public synchronized long append(byte[] message) throws IOException {
        if (syncError != null) throw new IOException("An earlier disk sync failed", syncError);
        if (message.length > MAX_MESSAGE_SIZE) throw new IllegalArgumentException("Message too long");

        long recordSize = Record.HEADER_SIZE + message.length;
        boolean isFull = active.size() + recordSize > maxSegmentSize;

        if (active.size() > 0 && isFull) {
            active.sync();          // the timer only looks at the active segment
            active.saveIndex();
            openSegment(active.nextOffset());
        }
        return active.append(message);
    }

    public synchronized byte[] read(long offset) throws IOException {
        // 1. find the segment that holds this offset
        Map.Entry<Long, Segment> entry = segments.floorEntry(offset);
        // 2. if there is none, throw IndexOutOfBoundsException
        if(entry == null) throw new IndexOutOfBoundsException("No message at offset " + offset);
        // 3. ask that segment to read it
        return entry.getValue().read(offset);
    }

    /** Stops two brokers from writing to the same files. The OS releases the lock even after kill -9. */
    private FileChannel lockFolder() throws IOException {
        FileChannel channel = FileChannel.open(dir.resolve(".lock"), StandardOpenOption.CREATE, StandardOpenOption.WRITE);
        try {
            if (channel.tryLock() != null) return channel;
        } catch (OverlappingFileLockException e) {
            // already open in this same program
        }
        channel.close();
        throw new IOException("Already in use by another Kafkait: " + dir);
    }

    /** The offset the next message will get. */
    public synchronized long nextOffset() {
        return active.nextOffset();
    }

    private void openSegment(long baseOffset) throws IOException {
        Path file = dir.resolve(String.format("%020d.log", baseOffset));
        active = new Segment(file, baseOffset, syncEveryMs == 0);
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

    private ScheduledExecutorService startSyncTimer() {
        ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(task -> {
            Thread thread = new Thread(task, "kafkait-sync");
            thread.setDaemon(true);     // don't keep the program running just for this
            return thread;
        });
        timer.scheduleWithFixedDelay(this::syncActive, syncEveryMs, syncEveryMs, TimeUnit.MILLISECONDS);
        return timer;
    }

    private synchronized void syncActive() {
        try {
            active.sync();
        } catch (IOException e) {
            syncError = e;      // nobody is waiting for this thread, so tell the next append
        }
    }

    synchronized boolean hasUnsyncedData() {
        return active.hasUnsyncedData();
    }

    @Override
    public synchronized void close() throws IOException {
        if (syncTimer != null) syncTimer.shutdown();
        try (lock) {
            for (Segment segment : segments.values()) {
                segment.close();
            }
        }
    }
}
