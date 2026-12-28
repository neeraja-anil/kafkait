package dev.kafkait.net;

import dev.kafkait.group.StaleMemberException;
import dev.kafkait.net.Client.Progress;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

/**
 * One member of a consumer group. The server decides which partitions it reads.
 *
 * <p>Your code calls poll and commit from one thread. A second thread sends heartbeats, so a slow message
 * is fine. But if you don't call poll for too long, your code is probably stuck, so the consumer leaves the
 * group and lets the others take over. The next poll joins again.
 */
public final class Consumer implements AutoCloseable {

    public record Message(int partition, long offset, byte[] value) {}

    private static final long HEARTBEAT_EVERY_MS = 1000;
    private static final long MAX_POLL_INTERVAL_MS = 5 * 60 * 1000;

    private final Client client;
    private final String topic;
    private final String group;
    private final long maxPollIntervalMs;
    private final ScheduledExecutorService heartbeats;

    // both threads use everything below, so hold this lock first
    private final ReentrantLock lock = new ReentrantLock();
    private String memberId;
    private boolean joined;
    private boolean closed;
    private List<Integer> partitions = List.of();   // what the server gave us
    private Integer busyWith;                       // the partition of the message being processed, or null
    private long lastPoll;
    private int turn;                               // so that one busy partition can't starve the others
    private IOException heartbeatError;             // the next poll throws it

    public Consumer(String host, int port, String topic, String group) throws IOException {
        this(host, port, topic, group, MAX_POLL_INTERVAL_MS);
    }

    /** maxPollIntervalMs is the longest your code may take between two polls. */
    public Consumer(String host, int port, String topic, String group, long maxPollIntervalMs) throws IOException {
        this(host, port, topic, group, maxPollIntervalMs, HEARTBEAT_EVERY_MS);
    }

    Consumer(String host, int port, String topic, String group, long maxPollIntervalMs, long heartbeatEveryMs)
            throws IOException {
        this.topic = topic;
        this.group = group;
        this.maxPollIntervalMs = maxPollIntervalMs;
        client = new Client(host, port);
        try {
            lastPoll = now();
            join();
        } catch (IOException e) {
            client.close();
            throw e;
        }
        heartbeats = Executors.newSingleThreadScheduledExecutor(task -> {
            Thread thread = new Thread(task, "kafkait-heartbeat");
            thread.setDaemon(true);
            return thread;
        });
        heartbeats.scheduleWithFixedDelay(this::beat, heartbeatEveryMs, heartbeatEveryMs, TimeUnit.MILLISECONDS);
    }

    /** The partitions this consumer reads at the moment. */
    public List<Integer> partitions() {
        lock.lock();
        try {
            return partitions;
        } finally {
            lock.unlock();
        }
    }

    /** The next message, or null if there is nothing new. It returns the same message until you commit it. */
    public Message poll() throws IOException {
        int partitionCount;
        lock.lock();
        try {
            if (heartbeatError != null) throw heartbeatError;
            lastPoll = now();
            finishedWork();
            if (!joined) join();
            partitionCount = partitions.size();
        } finally {
            lock.unlock();
        }

        for (int i = 0; i < partitionCount; i++) {
            Integer partition = startWork();
            if (partition == null) return null;

            Progress progress = client.progress(group, topic, partition);
            if (progress.next() < progress.end()) {
                return new Message(partition, progress.next(), client.fetch(topic, partition, progress.next()));
            }
        }
        lock.lock();
        try {
            finishedWork();     // nothing to process
        } finally {
            lock.unlock();
        }
        return null;
    }

    /**
     * Call this after you have finished with a message, and before the next poll. Returns false if the
     * partition is no longer ours. Its new owner will read the message again, so processing it twice
     * must be harmless.
     */
    public boolean commit(Message message) throws IOException {
        lock.lock();
        try {
            client.commit(group, topic, memberId, message.partition(), message.offset() + 1);
            finishedWork();
            return true;
        } catch (StaleMemberException e) {
            heartbeat();        // find out which partitions we have now
            return false;
        } finally {
            lock.unlock();
        }
    }

    /** Picks the next partition and marks it as busy, so the server won't give it away while we use it. */
    private Integer startWork() {
        lock.lock();
        try {
            busyWith = partitions.isEmpty() ? null : partitions.get(Math.floorMod(turn++, partitions.size()));
            return busyWith;
        } finally {
            lock.unlock();
        }
    }

    // The methods below need the lock, except beat, which takes it itself

    private void finishedWork() throws IOException {
        boolean someoneIsWaiting = busyWith != null && !partitions.contains(busyWith);
        busyWith = null;
        if (someoneIsWaiting) heartbeat();      // tell the server right away
    }

    private void join() throws IOException {
        memberId = client.joinGroup(group, topic);
        joined = true;
        heartbeat();
    }

    /** Tells the server which partitions we are using, and learns which ones we should use. */
    private void heartbeat() throws IOException {
        if (!joined) return;
        try {
            List<Integer> before;
            do {
                before = inUse();
                partitions = client.heartbeat(group, topic, memberId, before);
                // if we lost a partition we weren't busy with, confirm it at once, so its new owner can start
            } while (!inUse().containsAll(before));
        } catch (StaleMemberException e) {
            // the server gave up on us; the next poll joins again
            joined = false;
            partitions = List.of();
        }
    }

    private List<Integer> inUse() {
        if (busyWith == null || partitions.contains(busyWith)) return partitions;
        List<Integer> all = new ArrayList<>(partitions);
        all.add(busyWith);
        return all;
    }

    /** Runs on the heartbeat thread. */
    private void beat() {
        lock.lock();
        try {
            if (closed || !joined || heartbeatError != null) return;
            if (now() - lastPoll > maxPollIntervalMs) {
                // the program is alive, but whoever calls poll is stuck
                client.leaveGroup(group, topic, memberId);
                joined = false;
                partitions = List.of();
            } else {
                heartbeat();
            }
        } catch (IOException e) {
            heartbeatError = e;
        } finally {
            lock.unlock();
        }
    }

    private static long now() {
        return System.nanoTime() / 1_000_000;
    }

    /** Leaves the group, so the others can take over straight away. */
    @Override
    public void close() throws IOException {
        lock.lock();
        try (client) {
            if (closed) return;
            closed = true;
            heartbeats.shutdown();
            if (joined) client.leaveGroup(group, topic, memberId);
        } finally {
            lock.unlock();
        }
    }
}
