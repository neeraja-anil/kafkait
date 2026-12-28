package dev.kafkait.topic;

import dev.kafkait.group.GroupCoordinator;
import dev.kafkait.group.OffsetStore;
import dev.kafkait.group.StaleMemberException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Stream;

/** Holds every topic, creates new ones, and finds the existing ones again on startup. */
public final class Broker implements AutoCloseable {

    static final int MAX_PARTITIONS = 100;              // each one uses open files and a thread
    private static final long SESSION_TIMEOUT_MS = 5000;    // a consumer silent for longer is treated as dead
    private static final String SUFFIX = ".topic";      // payments.topic contains "3"

    private final Path dataDir;
    private final long maxSegmentSize;
    private final long syncEveryMs;
    private final Map<String, Topic> topics = new TreeMap<>();
    private final OffsetStore offsets;
    private final GroupCoordinator groups;

    public Broker(Path dataDir, long maxSegmentSize, long syncEveryMs) throws IOException {
        this(dataDir, maxSegmentSize, syncEveryMs, SESSION_TIMEOUT_MS);
    }

    public Broker(Path dataDir, long maxSegmentSize, long syncEveryMs, long sessionTimeoutMs) throws IOException {
        this.groups = new GroupCoordinator(sessionTimeoutMs);
        this.dataDir = dataDir;
        this.maxSegmentSize = maxSegmentSize;
        this.syncEveryMs = syncEveryMs;
        Files.createDirectories(dataDir);
        offsets = new OffsetStore(dataDir.resolve("__offsets"), maxSegmentSize, syncEveryMs);

        try {
            loadTopics();
            fixOffsets();
        } catch (IOException e) {
            close();
            throw e;
        }
    }

    public synchronized void createTopic(String name, int partitionCount) throws IOException {
        if (topics.containsKey(name)) throw new IllegalArgumentException("Topic already exists: " + name);
        if (partitionCount > MAX_PARTITIONS) {
            throw new IllegalArgumentException("A topic can have at most " + MAX_PARTITIONS + " partitions");
        }

        Topic topic = openTopic(name, partitionCount);
        try {
            saveTopicFile(name, partitionCount);        // last, so a half-created topic doesn't count
        } catch (IOException e) {
            topic.close();
            throw e;
        }
        topics.put(name, topic);
    }

    public synchronized Topic topic(String name) {
        Topic topic = topics.get(name);
        if (topic == null) throw new IllegalArgumentException("No topic named " + name);
        return topic;
    }

    /** Commits for a group that has no consumers at the moment. */
    public void commit(String group, String topic, int partition, long nextOffset) throws IOException {
        commit(group, topic, null, partition, nextOffset);
    }

    /** Remembers that this group should read nextOffset next. Only the partition's current owner may do this. */
    public void commit(String group, String topic, String memberId, int partition, long nextOffset)
            throws IOException {
        long end = topic(topic).nextOffset(partition);
        if (nextOffset < 0 || nextOffset > end) {
            throw new IllegalArgumentException("Can't commit offset " + nextOffset + ", the partition ends at " + end);
        }
        groups.runAsOwner(group, topic, memberId, partition,
                () -> offsets.commit(group, topic, partition, nextOffset));
    }

    /** The offset this group should read next in this partition. */
    public long committed(String group, String topic, int partition) {
        topic(topic).nextOffset(partition);     // check that the topic and partition exist
        return offsets.committed(group, topic, partition);
    }

    /** Adds a consumer to a group and returns its member id. */
    public String joinGroup(String group, String topic) {
        return groups.join(group, topic, topic(topic).partitionCount());
    }

    /** Keeps a consumer in its group, and returns the partitions it should use from now on. */
    public List<Integer> heartbeat(String group, String topic, String memberId, List<Integer> inUse)
            throws StaleMemberException {
        return groups.heartbeat(group, topic, memberId, inUse);
    }

    public void leaveGroup(String group, String topic, String memberId) {
        groups.leave(group, topic, memberId);
    }

    /** Every topic name with its number of partitions. */
    public synchronized Map<String, Integer> partitionCounts() {
        Map<String, Integer> counts = new TreeMap<>();
        topics.forEach((name, topic) -> counts.put(name, topic.partitionCount()));
        return counts;
    }

    public record PartitionStatus(String topic, int partition, long messages) {}

    /** One group in one partition. The owner is a short member id, or null if nobody reads it now. */
    public record GroupStatus(String group, String topic, int partition, long next, long end, String owner) {}

    public record Status(int consumers, List<PartitionStatus> partitions, List<GroupStatus> groups) {}

    /** What is going on right now, for the dashboard. */
    public Status status() {
        Map<String, Integer> counts = partitionCounts();
        Map<String, Set<String>> topicsByGroup = offsets.groups();
        Map<List<String>, Map<Integer, String>> owners = new HashMap<>();
        int consumers = 0;
        for (GroupCoordinator.Members members : groups.members()) {
            consumers += members.count();
            owners.put(List.of(members.group(), members.topic()), members.owners());
            if (members.count() > 0) {      // it may not have committed anything yet
                topicsByGroup.computeIfAbsent(members.group(), group -> new TreeSet<>()).add(members.topic());
            }
        }

        List<PartitionStatus> partitions = new ArrayList<>();
        counts.forEach((name, count) -> {
            for (int p = 0; p < count; p++) partitions.add(new PartitionStatus(name, p, topic(name).nextOffset(p)));
        });

        List<GroupStatus> progress = new ArrayList<>();
        topicsByGroup.forEach((group, names) -> {
            for (String name : names) {
                Map<Integer, String> owner = owners.getOrDefault(List.of(group, name), Map.of());
                for (int p = 0; p < counts.getOrDefault(name, 0); p++) {
                    long next = offsets.committed(group, name, p);      // before the end, so lag is never negative
                    String id = owner.get(p);
                    progress.add(new GroupStatus(group, name, p, next, topic(name).nextOffset(p),
                            id == null ? null : id.substring(0, 8)));
                }
            }
        });
        return new Status(consumers, partitions, progress);
    }

    private Topic openTopic(String name, int partitionCount) throws IOException {
        return new Topic(dataDir, name, partitionCount, maxSegmentSize, syncEveryMs);
    }

    private void saveTopicFile(String name, int partitionCount) throws IOException {
        // write a temporary file and rename it, so a crash can't leave a half-written one
        Path temporary = dataDir.resolve(name + SUFFIX + ".tmp");
        Files.writeString(temporary, String.valueOf(partitionCount), StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE, StandardOpenOption.SYNC);
        Files.move(temporary, dataDir.resolve(name + SUFFIX), StandardCopyOption.ATOMIC_MOVE);
    }

    private void loadTopics() throws IOException {
        List<Path> files;
        try (Stream<Path> paths = Files.list(dataDir)) {
            files = paths.filter(path -> path.getFileName().toString().endsWith(SUFFIX)).sorted().toList();
        }

        for (Path file : files) {
            String fileName = file.getFileName().toString();
            String name = fileName.substring(0, fileName.length() - SUFFIX.length());
            try {
                topics.put(name, openTopic(name, Integer.parseInt(Files.readString(file).trim())));
            } catch (IllegalArgumentException e) {      // not a number, or not a valid topic
                throw new IOException("Damaged topic file: " + file, e);
            }
        }
    }

    @Override
    public synchronized void close() throws IOException {
        IOException firstError = null;
        try {
            offsets.close();
        } catch (IOException e) {
            firstError = e;
        }
        for (Topic topic : topics.values()) {
            try {
                topic.close();
            } catch (IOException e) {
                if (firstError == null) firstError = e;     // still close the others
                else firstError.addSuppressed(e);
            }
        }
        if (firstError != null) throw firstError;
    }

    private void fixOffsets() throws IOException {
        for (GroupStatus group : status().groups()) {
            if (group.next() > group.end()) {
                System.err.println("Group " + group.group() + " was past the end of " + group.topic()
                        + " partition " + group.partition() + ", moved from " + group.next() + " to " + group.end());
                offsets.commit(group.group(), group.topic(), group.partition(), group.end() );
            }
        }
    }
}
