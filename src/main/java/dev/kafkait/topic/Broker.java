package dev.kafkait.topic;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Stream;

/** Holds every topic, creates new ones, and finds the existing ones again on startup. */
public final class Broker implements AutoCloseable {

    static final int MAX_PARTITIONS = 100;              // each one uses open files and a thread
    private static final String SUFFIX = ".topic";      // payments.topic contains "3"

    private final Path dataDir;
    private final long maxSegmentSize;
    private final long syncEveryMs;
    private final Map<String, Topic> topics = new TreeMap<>();

    public Broker(Path dataDir, long maxSegmentSize, long syncEveryMs) throws IOException {
        this.dataDir = dataDir;
        this.maxSegmentSize = maxSegmentSize;
        this.syncEveryMs = syncEveryMs;
        Files.createDirectories(dataDir);

        try {
            loadTopics();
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

    /** Every topic name with its number of partitions. */
    public synchronized Map<String, Integer> partitionCounts() {
        Map<String, Integer> counts = new TreeMap<>();
        topics.forEach((name, topic) -> counts.put(name, topic.partitionCount()));
        return counts;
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
}
