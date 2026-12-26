package dev.kafkait.log;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;

import static dev.kafkait.log.Record.encode;

public final class Segment implements AutoCloseable{
    private final FileChannel channel;
    private final List<Long> positions = new ArrayList<>();
    private long endPosition = 0;
    private final long baseOffset;

    public Segment(Path file, long baseOffset) throws IOException {
        this.baseOffset = baseOffset;
        channel = FileChannel.open(file,
                StandardOpenOption.CREATE,
                StandardOpenOption.READ,
                StandardOpenOption.WRITE
        );
        try {
            loadPositions();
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
        positions.add(start);
        // 5. return the offset
        return baseOffset + positions.size() - 1;
    }

    public synchronized byte[] read(long offset) throws IOException {
        // 1. reject offsets that don't exist
        long relative = offset - baseOffset;
        if (relative < 0 || relative >=positions.size()) throw new IndexOutOfBoundsException("No message at offset " + offset);

        // 2. find where this record starts
        int index = (int) relative;
        long start = positions.get(index);

        // 3. it ends where the next record starts, or at endPosition if it is the last one
        boolean isLast = index == positions.size() - 1;
        long end = isLast ? endPosition : positions.get(index + 1);

        // 4. read until the buffer is full
        ByteBuffer buffer = ByteBuffer.allocate((int) (end - start));
        readFully(buffer, start);
        return Record.decode(buffer);
    }

    @Override
    public synchronized void close() throws IOException {
        channel.close();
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
            // read the 4-byte length
            ByteBuffer lengthBuffer = ByteBuffer.allocate(Integer.BYTES);
            readFully(lengthBuffer, position);
            int length = lengthBuffer.getInt();

            if (length < 0 || length > Record.MAX_MESSAGE_SIZE) {
                throw new IOException("Damaged record at byte " + position);
            }

            // work out where the next record starts
            long next = position + Record.HEADER_SIZE + length;
            if(next > fileSize) break;

            positions.add(position);
            position = next;
        }

        if (position < fileSize) channel.truncate(position);
        endPosition = position;
    }

    public synchronized long size() {
        return endPosition;
    }

    public synchronized long nextOffset() {
        return baseOffset + positions.size();
    }
}
