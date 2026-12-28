package dev.kafkait.group;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.LongSupplier;

/**
 * Knows which consumers are in each group, and gives every partition to exactly one of them.
 *
 * <p>Members must send heartbeats. One that stays silent for too long is removed, and its partitions
 * go to the others. Nothing is saved to disk: after a restart, consumers simply join again.
 */
public final class GroupCoordinator {

    /** A group reads one topic. The same group name on another topic is a separate team. */
    private record Key(String group, String topic) {}

    private static final class Group {
        final int partitionCount;
        final Map<String, Long> lastHeartbeat = new LinkedHashMap<>();   // member id → time, in joining order

        Group(int partitionCount) {
            this.partitionCount = partitionCount;
        }
    }

    private final long sessionTimeoutMs;
    private final LongSupplier clock;           // milliseconds; tests use a fake one
    private final Map<Key, Group> groups = new HashMap<>();

    public GroupCoordinator(long sessionTimeoutMs) {
        this(sessionTimeoutMs, () -> System.nanoTime() / 1_000_000);
    }

    GroupCoordinator(long sessionTimeoutMs, LongSupplier clock) {
        this.sessionTimeoutMs = sessionTimeoutMs;
        this.clock = clock;
    }

    /** Adds a consumer and returns its member id. */
    public synchronized String join(String group, String topic, int partitionCount) {
        OffsetStore.checkGroupName(group);
        Group members = groups.computeIfAbsent(new Key(group, topic), key -> new Group(partitionCount));
        removeSilentMembers(members);

        String memberId = UUID.randomUUID().toString();
        members.lastHeartbeat.put(memberId, clock.getAsLong());
        return memberId;
    }

    /** "I'm still here." Returns the partitions this member should read now. */
    public synchronized List<Integer> heartbeat(String group, String topic, String memberId)
            throws UnknownMemberException {
        Group members = groups.get(new Key(group, topic));
        if (members != null) removeSilentMembers(members);
        if (members == null || !members.lastHeartbeat.containsKey(memberId)) {
            throw new UnknownMemberException("Not a member of group " + group + ", join again");
        }

        members.lastHeartbeat.put(memberId, clock.getAsLong());
        return partitionsOf(members, memberId);
    }

    public synchronized void leave(String group, String topic, String memberId) {
        Key key = new Key(group, topic);
        Group members = groups.get(key);
        if (members == null) return;

        members.lastHeartbeat.remove(memberId);
        if (members.lastHeartbeat.isEmpty()) groups.remove(key);
    }

    private void removeSilentMembers(Group members) {
        long now = clock.getAsLong();
        members.lastHeartbeat.values().removeIf(last -> now - last > sessionTimeoutMs);
    }

    /** Deals out the partitions like cards: with 3 partitions and 2 members, the first gets 0 and 2. */
    private static List<Integer> partitionsOf(Group members, String memberId) {
        List<String> ids = new ArrayList<>(members.lastHeartbeat.keySet());
        List<Integer> partitions = new ArrayList<>();
        for (int p = ids.indexOf(memberId); p < members.partitionCount; p += ids.size()) {
            partitions.add(p);
        }
        return partitions;
    }
}
