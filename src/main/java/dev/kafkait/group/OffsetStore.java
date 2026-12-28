package dev.kafkait.group;

import dev.kafkait.log.Log;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * Remembers how far each group has read in each partition.
 *
 * <p>Every commit is appended to a Log. On startup we read them all again, and the last one wins.
 */
public final class OffsetStore implements AutoCloseable {

    private record Key(String group, String topic, int partition) {}

    private final Log log;
    private final Map<Key, Long> offsets = new HashMap<>();

    public OffsetStore(Path dir, long maxSegmentSize, long syncEveryMs) throws IOException {
        log = new Log(dir, maxSegmentSize, syncEveryMs);
        try {
            load();
        } catch (IOException e) {
            log.close();
            throw e;
        }
    }

    /** Saves the offset this group should read next, so after finishing message 6, commit 7. */
    public synchronized void commit(String group, String topic, int partition, long nextOffset) throws IOException {
        checkGroupName(group);

        Key key = new Key(group, topic, partition);
        Long current = offsets.get(key);
        if (current != null && current == nextOffset) return;      // nothing changed

        log.append(encode(key, nextOffset));
        offsets.put(key, nextOffset);
    }

    /** The offset this group should read next. A new group starts at 0. */
    public synchronized long committed(String group, String topic, int partition) {
        return offsets.getOrDefault(new Key(group, topic, partition), 0L);
    }

    /** Every group that has committed something, with the topics it reads. */
    public synchronized Map<String, Set<String>> groups() {
        Map<String, Set<String>> groups = new TreeMap<>();
        for (Key key : offsets.keySet()) {
            groups.computeIfAbsent(key.group(), group -> new TreeSet<>()).add(key.topic());
        }
        return groups;
    }

    static void checkGroupName(String group) {
        if (!group.matches("[a-zA-Z0-9._-]{1,100}")) throw new IllegalArgumentException("Invalid group name: " + group);
    }

    private void load() throws IOException {
        for (long i = 0; i < log.nextOffset(); i++) {
            byte[] commit;
            try {
                commit = log.read(i);
            } catch (IllegalArgumentException e) {
                throw new IOException("Damaged commit at offset " + i, e);
            }
            DataInputStream in = new DataInputStream(new ByteArrayInputStream(commit));
            Key key = new Key(in.readUTF(), in.readUTF(), in.readInt());
            offsets.put(key, in.readLong());        // replaces any older commit
        }
    }

    private static byte[] encode(Key key, long nextOffset) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeUTF(key.group());
        out.writeUTF(key.topic());
        out.writeInt(key.partition());
        out.writeLong(nextOffset);
        return bytes.toByteArray();
    }

    @Override
    public void close() throws IOException {
        log.close();
    }
}
