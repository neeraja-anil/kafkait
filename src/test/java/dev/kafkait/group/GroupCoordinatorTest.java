package dev.kafkait.group;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import org.junit.jupiter.api.Test;

class GroupCoordinatorTest {

    private long now = 0;       // a fake clock, so the tests don't have to wait
    private final GroupCoordinator groups = new GroupCoordinator(5000, () -> now);

    @Test
    void sharesPartitionsBetweenMembers() throws Exception {
        String a = join("ledger");
        assertEquals(List.of(0, 1, 2), partitions("ledger", a));

        String b = join("ledger");
        assertEquals(List.of(0, 2), partitions("ledger", a));
        assertEquals(List.of(1), partitions("ledger", b));

        String c = join("ledger");
        String d = join("ledger");
        assertEquals(List.of(0), partitions("ledger", a));
        assertEquals(List.of(1), partitions("ledger", b));
        assertEquals(List.of(2), partitions("ledger", c));
        assertEquals(List.of(), partitions("ledger", d));       // more members than partitions
    }

    @Test
    void keepsGroupsSeparate() throws Exception {
        String ledger = join("ledger");
        String email = join("email");

        assertEquals(List.of(0, 1, 2), partitions("ledger", ledger));
        assertEquals(List.of(0, 1, 2), partitions("email", email));
        assertThrows(UnknownMemberException.class, () -> partitions("email", ledger));
    }

    @Test
    void sharesAgainWhenAMemberLeaves() throws Exception {
        String a = join("ledger");
        String b = join("ledger");

        groups.leave("ledger", "payments", a);

        assertEquals(List.of(0, 1, 2), partitions("ledger", b));
        assertThrows(UnknownMemberException.class, () -> partitions("ledger", a));
    }

    @Test
    void removesAMemberThatGoesSilent() throws Exception {
        String a = join("ledger");
        String b = join("ledger");

        now = 4000;
        assertEquals(List.of(1), partitions("ledger", b));              // a still has some time
        now = 5001;
        assertEquals(List.of(0, 1, 2), partitions("ledger", b));        // a was silent for too long
        assertThrows(UnknownMemberException.class, () -> partitions("ledger", a));
    }

    private String join(String group) {
        return groups.join(group, "payments", 3);
    }

    private List<Integer> partitions(String group, String memberId) throws UnknownMemberException {
        return groups.heartbeat(group, "payments", memberId);
    }
}
