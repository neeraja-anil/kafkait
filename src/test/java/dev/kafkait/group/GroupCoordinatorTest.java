package dev.kafkait.group;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class GroupCoordinatorTest {

    private long now = 0;       // a fake clock, so the tests don't have to wait
    private final Map<String, List<Integer>> inUse = new HashMap<>();
    private final GroupCoordinator groups = new GroupCoordinator(5000, () -> now);

    @Test
    void sharesPartitionsBetweenMembers() throws Exception {
        String a = join("ledger");
        String b = join("ledger");
        settle(a, b);
        assertEquals(List.of(0, 2), partitions("ledger", a));
        assertEquals(List.of(1), partitions("ledger", b));

        String c = join("ledger");
        String d = join("ledger");
        settle(a, b, c, d);
        assertEquals(List.of(0), partitions("ledger", a));
        assertEquals(List.of(1), partitions("ledger", b));
        assertEquals(List.of(2), partitions("ledger", c));
        assertEquals(List.of(), partitions("ledger", d));       // more members than partitions
    }

    @Test
    void waitsUntilTheOldOwnerLetsGo() throws Exception {
        String a = join("ledger");
        assertEquals(List.of(0, 1, 2), partitions("ledger", a));

        String b = join("ledger");
        assertEquals(List.of(), partitions("ledger", b));       // a doesn't know about b yet
        assertEquals(List.of(0, 2), partitions("ledger", a));   // now we have told a to stop reading 1
        assertEquals(List.of(), partitions("ledger", b));       // but a may not have seen that yet

        assertEquals(List.of(0, 2), partitions("ledger", a));   // a answers, so it has let go
        assertEquals(List.of(1), partitions("ledger", b));
    }

    @Test
    void aBusyMemberKeepsAPartitionUntilItIsDone() throws Exception {
        String a = join("ledger");
        partitions("ledger", a);
        String b = join("ledger");

        for (int i = 0; i < 3; i++) {
            // a should give up partition 1, but it is still processing a message from it
            assertEquals(List.of(0, 2), groups.heartbeat("ledger", "payments", a, List.of(0, 1, 2)));
            assertEquals(List.of(), partitions("ledger", b));
            assertTrue(canCommit(a, 1));
        }

        groups.heartbeat("ledger", "payments", a, List.of(0, 2));
        assertEquals(List.of(1), partitions("ledger", b));
        assertFalse(canCommit(a, 1));
    }

    @Test
    void onlyTheOwnerCanCommit() throws Exception {
        String a = join("ledger");
        assertEquals(List.of(0, 1, 2), partitions("ledger", a));
        String b = join("ledger");
        assertTrue(canCommit(a, 1));
        assertFalse(canCommit(b, 1));

        now = 5001;         // a froze, so b takes over
        assertEquals(List.of(0, 1, 2), partitions("ledger", b));
        assertTrue(canCommit(b, 1));
        assertFalse(canCommit(a, 1));

        // nobody can commit from outside while the group is active
        assertThrows(IllegalArgumentException.class, () -> groups.runAsOwner("ledger", "payments", null, 1, () -> {}));
        groups.runAsOwner("email", "payments", null, 1, () -> {});
    }

    @Test
    void aSlowMemberKeepsItsPartitionsIfNobodyElseNeedsThem() throws Exception {
        String a = join("ledger");
        partitions("ledger", a);

        now = 60_000;
        assertTrue(canCommit(a, 0));
        assertEquals(List.of(0, 1, 2), partitions("ledger", a));
    }

    @Test
    void keepsGroupsSeparate() throws Exception {
        String ledger = join("ledger");
        String email = join("email");

        assertEquals(List.of(0, 1, 2), partitions("ledger", ledger));
        assertEquals(List.of(0, 1, 2), partitions("email", email));
        assertThrows(StaleMemberException.class, () -> partitions("email", ledger));
    }

    @Test
    void sharesAgainWhenAMemberLeaves() throws Exception {
        String a = join("ledger");
        String b = join("ledger");
        settle(a, b);

        groups.leave("ledger", "payments", a);

        assertEquals(List.of(0, 1, 2), partitions("ledger", b));
        assertThrows(StaleMemberException.class, () -> partitions("ledger", a));
    }

    @Test
    void removesAMemberThatGoesSilent() throws Exception {
        String a = join("ledger");
        String b = join("ledger");
        settle(a, b);

        now = 4000;
        assertEquals(List.of(1), partitions("ledger", b));              // a still has some time
        now = 5001;
        assertEquals(List.of(0, 1, 2), partitions("ledger", b));        // a was silent for too long
        assertThrows(StaleMemberException.class, () -> partitions("ledger", a));
    }

    /** Everyone sends a few heartbeats, so all partitions reach their new owners. */
    private void settle(String... members) throws Exception {
        for (int round = 0; round < 3; round++) {
            for (String member : members) partitions("ledger", member);
        }
    }

    private boolean canCommit(String memberId, int partition) throws Exception {
        try {
            groups.runAsOwner("ledger", "payments", memberId, partition, () -> {});
            return true;
        } catch (StaleMemberException e) {
            return false;
        }
    }

    private String join(String group) {
        return groups.join(group, "payments", 3);
    }

    private List<Integer> partitions(String group, String memberId) throws StaleMemberException {
        List<Integer> partitions =
                groups.heartbeat(group, "payments", memberId, inUse.getOrDefault(memberId, List.of()));
        inUse.put(memberId, partitions);
        return partitions;
    }
}
