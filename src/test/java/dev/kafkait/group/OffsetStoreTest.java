package dev.kafkait.group;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class OffsetStoreTest {

    @TempDir
    Path dir;

    @Test
    void keepsGroupsTopicsAndPartitionsSeparate() throws Exception {
        try (OffsetStore store = open()) {
            store.commit("ledger", "payments", 0, 7);
            store.commit("email", "payments", 0, 3);

            assertEquals(7, store.committed("ledger", "payments", 0));
            assertEquals(3, store.committed("email", "payments", 0));
            assertEquals(0, store.committed("ledger", "payments", 1));
            assertEquals(0, store.committed("ledger", "refunds", 0));
        }
    }

    @Test
    void remembersTheLastCommitAfterReopening() throws Exception {
        try (OffsetStore store = open()) {
            for (int offset = 1; offset <= 250; offset++) {
                store.commit("ledger", "payments", 0, offset);
            }
            store.commit("email", "payments", 0, 9);
            store.commit("email", "payments", 0, 4);        // going back is allowed, to read again
        }

        try (OffsetStore store = open()) {
            assertEquals(250, store.committed("ledger", "payments", 0));
            assertEquals(4, store.committed("email", "payments", 0));
        }
    }

    @Test
    void rejectsABadGroupName() throws Exception {
        try (OffsetStore store = open()) {
            assertThrows(IllegalArgumentException.class, () -> store.commit("", "payments", 0, 1));
            assertThrows(IllegalArgumentException.class, () -> store.commit("a b", "payments", 0, 1));
        }
    }

    private OffsetStore open() throws IOException {
        return new OffsetStore(dir, 1000, 1000);
    }
}
