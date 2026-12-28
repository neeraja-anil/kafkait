package dev.kafkait.group;

import java.io.IOException;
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
 * go to the others. A living member keeps a partition until it has let go of it, so two members never
 * own the same one. Nothing is saved to disk: after a restart, consumers simply join again.
 */
public final class GroupCoordinator {

    /** A group reads one topic. The same group name on another topic is a separate team. */
    private record Key(String group, String topic) {}

    private static final class Group {
        final int partitionCount;
        final Map<String, Long> lastHeartbeat = new LinkedHashMap<>();   // member id → time, in joining order
        final Map<Integer, String> owners = new HashMap<>();             // partition → member id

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

    /** "I'm still here, and I'm using these partitions." Returns the ones this member should use from now on. */
    public synchronized List<Integer> heartbeat(String group, String topic, String memberId, List<Integer> inUse)
            throws StaleMemberException {
        Group members = groups.get(new Key(group, topic));
        if (members == null || !members.lastHeartbeat.containsKey(memberId)) {
            throw new StaleMemberException("Not a member of group " + group + ", join again");
        }
        members.lastHeartbeat.put(memberId, clock.getAsLong());
        removeSilentMembers(members);

        // it has let go of every partition that it doesn't mention
        members.owners.entrySet().removeIf(
                owner -> owner.getValue().equals(memberId) && !inUse.contains(owner.getKey()));

        // give it its fair share, except partitions that another member hasn't let go of yet
        List<Integer> partitions = new ArrayList<>();
        for (int partition : fairShare(members, memberId)) {
            members.owners.putIfAbsent(partition, memberId);
            if (members.owners.get(partition).equals(memberId)) partitions.add(partition);
        }
        return partitions;
    }

    /** The members of one group, and who owns which partition. */
    public record Members(String group, String topic, int count, Map<Integer, String> owners) {}

    public synchronized List<Members> members() {
        List<Members> all = new ArrayList<>();
        groups.forEach((key, group) -> {
            removeSilentMembers(group);
            all.add(new Members(key.group(), key.topic(), group.lastHeartbeat.size(), Map.copyOf(group.owners)));
        });
        return all;
    }

    public interface Action {
        void run() throws IOException;
    }

    /**
     * Runs a commit only if this member owns the partition. Nobody can take over the partition halfway.
     * Without a member id, the group must have no members.
     */
    public synchronized void runAsOwner(String group, String topic, String memberId, int partition, Action commit)
            throws IOException {
        Group members = groups.get(new Key(group, topic));
        if (memberId == null) {
            if (members != null) removeSilentMembers(members);
            if (members != null && !members.lastHeartbeat.isEmpty()) {
                throw new IllegalArgumentException("Group " + group + " has active consumers");
            }
        } else if (members == null || !memberId.equals(members.owners.get(partition))) {
            throw new StaleMemberException("Partition " + partition + " no longer belongs to this consumer");
        }
        commit.run();
    }

    public synchronized void leave(String group, String topic, String memberId) {
        Key key = new Key(group, topic);
        Group members = groups.get(key);
        if (members == null) return;

        remove(members, memberId);
        if (members.lastHeartbeat.isEmpty()) groups.remove(key);
    }

    private void removeSilentMembers(Group members) {
        long now = clock.getAsLong();
        for (Map.Entry<String, Long> member : List.copyOf(members.lastHeartbeat.entrySet())) {
            if (now - member.getValue() > sessionTimeoutMs) remove(members, member.getKey());
        }
    }

    private static void remove(Group members, String memberId) {
        members.lastHeartbeat.remove(memberId);
        members.owners.values().removeIf(memberId::equals);
    }

    /** Deals out the partitions like cards: with 3 partitions and 2 members, the first gets 0 and 2. */
    private static List<Integer> fairShare(Group members, String memberId) {
        List<String> ids = new ArrayList<>(members.lastHeartbeat.keySet());
        List<Integer> partitions = new ArrayList<>();
        for (int p = ids.indexOf(memberId); p < members.partitionCount; p += ids.size()) {
            partitions.add(p);
        }
        return partitions;
    }
}
