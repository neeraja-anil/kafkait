package dev.kafkait.net;

import dev.kafkait.group.UnknownMemberException;
import dev.kafkait.net.Client.Progress;
import java.io.IOException;
import java.util.List;

/**
 * One member of a consumer group. The server decides which partitions it reads.
 *
 * <p>Use it from one thread, and call poll at least every few seconds, or the server will think it is dead.
 */
public final class Consumer implements AutoCloseable {

    public record Message(int partition, long offset, byte[] value) {}

    private static final long HEARTBEAT_EVERY_MS = 1000;

    private final Client client;
    private final String topic;
    private final String group;
    private final long heartbeatEveryMs;
    private String memberId;
    private List<Integer> partitions = List.of();
    private long lastHeartbeat;
    private int turn;                   // so that one busy partition can't starve the others

    public Consumer(String host, int port, String topic, String group) throws IOException {
        this(host, port, topic, group, HEARTBEAT_EVERY_MS);
    }

    Consumer(String host, int port, String topic, String group, long heartbeatEveryMs) throws IOException {
        this.topic = topic;
        this.group = group;
        this.heartbeatEveryMs = heartbeatEveryMs;
        client = new Client(host, port);
        try {
            memberId = client.joinGroup(group, topic);
            heartbeat();
        } catch (IOException e) {
            client.close();
            throw e;
        }
    }

    /** The partitions this consumer reads at the moment. */
    public List<Integer> partitions() {
        return partitions;
    }

    /** The next message, or null if there is nothing new. It returns the same message until you commit it. */
    public Message poll() throws IOException {
        if (now() - lastHeartbeat >= heartbeatEveryMs) heartbeat();

        for (int i = 0; i < partitions.size(); i++) {
            int partition = partitions.get(turn++ % partitions.size());
            Progress progress = client.progress(group, topic, partition);
            if (progress.next() < progress.end()) {
                return new Message(partition, progress.next(), client.fetch(topic, partition, progress.next()));
            }
        }
        return null;
    }

    /** Call this after you have finished with a message. */
    public void commit(Message message) throws IOException {
        client.commit(group, topic, message.partition(), message.offset() + 1);
    }

    private void heartbeat() throws IOException {
        try {
            partitions = client.heartbeat(group, topic, memberId);
        } catch (UnknownMemberException e) {
            // we were silent for too long and the server gave up on us, so start again as a new member
            memberId = client.joinGroup(group, topic);
            partitions = client.heartbeat(group, topic, memberId);
        }
        lastHeartbeat = now();
        turn = Math.floorMod(turn, Math.max(1, partitions.size()));
    }

    private static long now() {
        return System.nanoTime() / 1_000_000;
    }

    /** Leaves the group, so the others can take over straight away. */
    @Override
    public void close() throws IOException {
        try (client) {
            client.leaveGroup(group, topic, memberId);
        }
    }
}
