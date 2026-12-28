package dev.kafkait.topic;

import dev.kafkait.log.Log;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/** A named group of partitions. Each partition is its own Log, in its own folder, such as payments-0. */
public final class Topic implements AutoCloseable {

    /** Where a message was saved. */
    public record Location(int partition, long offset) {}

    private final List<Log> partitions = new ArrayList<>();
    private final AtomicInteger nextPartition = new AtomicInteger();   // for messages without a key

    public Topic(Path dataDir, String name, int partitionCount, long maxSegmentSize, long syncEveryMs)
            throws IOException {
        // the name becomes part of a folder name, so don't allow things like "../"
        if (!name.matches("[a-zA-Z0-9._-]{1,100}")) throw new IllegalArgumentException("Invalid topic name: " + name);
        if (partitionCount < 1) throw new IllegalArgumentException("A topic needs at least 1 partition");

        try {
            for (int i = 0; i < partitionCount; i++) {
                partitions.add(new Log(dataDir.resolve(name + "-" + i), maxSegmentSize, syncEveryMs));
            }
        } catch (IOException e) {
            close();        // close the partitions we already opened
            throw e;
        }
    }

    /** Saves a message. Messages with the same key always go to the same partition. The key can be null. */
    public Location append(byte[] key, byte[] message) throws IOException {
        int partition = choosePartition(key);
        return new Location(partition, partitions.get(partition).append(message));
    }

    public byte[] read(int partition, long offset) throws IOException {
        return partition(partition).read(offset);
    }

    /** The offset the next message in this partition will get. */
    public long nextOffset(int partition) {
        return partition(partition).nextOffset();
    }

    private Log partition(int partition) {
        if (partition < 0 || partition >= partitions.size()) {
            throw new IndexOutOfBoundsException("No partition " + partition);
        }
        return partitions.get(partition);
    }

    public int partitionCount() {
        return partitions.size();
    }

    private int choosePartition(byte[] key) {
        // no key: take turns. With a key: the same key always gives the same number
        int number = key == null ? nextPartition.getAndIncrement() : Arrays.hashCode(key);

        // floorMod and not %, because the number can be negative
        return Math.floorMod(number, partitions.size());
    }

    @Override
    public void close() throws IOException {
        IOException firstError = null;
        for (Log partition : partitions) {
            try {
                partition.close();
            } catch (IOException e) {
                if (firstError == null) firstError = e;     // still close the others
                else firstError.addSuppressed(e);
            }
        }
        if (firstError != null) throw firstError;
    }
}
