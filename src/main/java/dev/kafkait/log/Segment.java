package dev.kafkait.log;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32C;

import static dev.kafkait.log.Record.encode;

public final class Segment implements AutoCloseable{

    private static final int INDEX_INTERVAL = 100;
    private long messageCount = 0;
    private final FileChannel channel;
    private final List<Long> positions = new ArrayList<>();
    private long endPosition = 0;
    private final long baseOffset;
    private final Path indexFile;
    private final Path cutFile;         // a copy of everything we ever cut off
    private final boolean syncEveryWrite;
    private boolean unsynced = false;   // are there writes that may not be on disk yet?

    public Segment(Path file, long baseOffset, boolean syncEveryWrite) throws IOException {
        this.baseOffset = baseOffset;
        this.syncEveryWrite = syncEveryWrite;
        this.indexFile = file.resolveSibling(file.getFileName().toString().replace(".log", ".index"));
        this.cutFile = file.resolveSibling(file.getFileName() + ".cut");
        channel = FileChannel.open(file,
                StandardOpenOption.CREATE,
                StandardOpenOption.READ,
                StandardOpenOption.WRITE
        );
        try {
            if (!loadIndex()) loadPositions();
        } catch (IOException e) {
            channel.close();
            throw e;
        }
    }

    public synchronized long append(byte[] message) throws IOException {
        // 1. encode the message
        ByteBuffer record = encode(message);
        // 2. remember where this record starts
        long start = endPosition;

        // 3. write until the buffer is empty
        long writeAt = start;
        try {
            while (record.hasRemaining()){
                writeAt += channel.write(record, writeAt);
            }
            if (syncEveryWrite) channel.force(false);   // wait until it is really on disk
        } catch (IOException ioe) {
            try {
                channel.truncate(start);     // remove the half-written record
            } catch (IOException cleanupError) {
                ioe.addSuppressed(cleanupError);
            }
            throw ioe;      // the caller must know it failed
        }

        // 4. update endPosition and positions
        endPosition = writeAt;
        if (!syncEveryWrite) unsynced = true;
        track(start);
        // 5. return the offset
        return baseOffset + messageCount - 1;
    }

    public synchronized byte[] read(long offset) throws IOException {
        // 1. reject offsets that don't exist
        long relative = offset - baseOffset;
        if (relative < 0 || relative >= messageCount) throw new IndexOutOfBoundsException("No message at offset " + offset);

        // 2. jump to the nearest saved position
        long position = positions.get((int) (relative / INDEX_INTERVAL));

        // 3. skip the remaining records
        long skip = relative % INDEX_INTERVAL;
        for (int i = 0; i < skip; i++) {
            position += Record.HEADER_SIZE + readLength(position);
        }

        // 4. read this record
        ByteBuffer buffer = ByteBuffer.allocate(Record.HEADER_SIZE + readLength(position));
        readFully(buffer, position);
        return Record.decode(buffer);
    }

    @Override
    public synchronized void close() throws IOException {
        try {
            sync();
            saveIndex();
        } finally {
            channel.close();
        }
    }

    synchronized void sync() throws IOException {
        if (!unsynced) return;      // nothing new since the last sync
        channel.force(false);
        unsynced = false;
    }

    synchronized boolean hasUnsyncedData() {
        return unsynced;
    }

    synchronized void saveIndex() throws IOException {
        int dataSize = 2 * Long.BYTES + positions.size() * Long.BYTES;
        ByteBuffer buffer = ByteBuffer.allocate(dataSize + Integer.BYTES);

        buffer.putLong(messageCount);
        buffer.putLong(endPosition);
        for (long position : positions) {
            buffer.putLong(position);
        }
        buffer.putInt(indexChecksum(buffer.array(), dataSize));

        Files.write(indexFile, buffer.array());
    }

    private boolean loadIndex() throws IOException {
        // 1. is there an index file?
        if (!Files.exists(indexFile)) return false;
        ByteBuffer buffer = ByteBuffer.wrap(Files.readAllBytes(indexFile));

        // 2. is it complete and undamaged?
        int dataSize = buffer.capacity() - Integer.BYTES;
        if (dataSize < 2 * Long.BYTES) return false;
        if (buffer.getInt(dataSize) != indexChecksum(buffer.array(), dataSize)) return false;

        // 3. does it match the log file?
        long savedCount = buffer.getLong();
        long savedEnd = buffer.getLong();
        if (savedEnd != channel.size()) return false;

        // 4. all good, so use it
        while (buffer.position() < dataSize) {
            positions.add(buffer.getLong());
        }
        messageCount = savedCount;
        endPosition = savedEnd;
        return true;
    }

    private static int indexChecksum(byte[] bytes, int size) {
        CRC32C crc = new CRC32C();
        crc.update(bytes, 0, size);
        return (int) crc.getValue();
    }

    private void readFully(ByteBuffer buffer, long position) throws IOException {
        while (buffer.hasRemaining()) {
            int bytesRead = channel.read(buffer, position);
            if (bytesRead == -1) throw new EOFException("File ended at byte " + position);
            position += bytesRead;
        }
        buffer.flip();
    }

    private void loadPositions() throws IOException {
        long fileSize = channel.size();
        long position = 0;

        while (fileSize - position >= Record.HEADER_SIZE) {
            long next = position + Record.HEADER_SIZE + readLength(position);
            if (next > fileSize) break;   // the last record is incomplete

            track(position);
            position = next;
        }

        if (position < fileSize) {
            saveCopy(position, fileSize);
            channel.truncate(position);
        }
        endPosition = position;
    }

    /**
     * The end of the file is probably a half-written record. But a damaged length looks the same, and then
     * good messages follow it. We can't tell which one it is, so keep a copy that a person can look at.
     */
    private void saveCopy(long from, long to) throws IOException {
        ByteBuffer bytes = ByteBuffer.allocate((int) (to - from));      // always smaller than one large record
        readFully(bytes, from);
        Files.write(cutFile, bytes.array(),
                StandardOpenOption.CREATE, StandardOpenOption.APPEND, StandardOpenOption.SYNC);
        System.err.println("Cut off " + bytes.capacity() + " bytes that could not be read, copy saved in " + cutFile);
    }

    public synchronized long size() {
        return endPosition;
    }

    public synchronized long nextOffset() {
        return baseOffset + messageCount;
    }

    private int readLength(long position) throws IOException {
        ByteBuffer buffer = ByteBuffer.allocate(Integer.BYTES);
        readFully(buffer, position);
        int length = buffer.getInt();
        if (length < 0 || length > Record.MAX_MESSAGE_SIZE) {
            throw new IOException("Damaged record at byte " + position);
        }
        return length;
    }

    private void track(long position) {
        if (messageCount % INDEX_INTERVAL == 0) positions.add(position);
        messageCount++;
    }
}
