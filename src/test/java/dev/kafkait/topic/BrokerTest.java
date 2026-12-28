package dev.kafkait.topic;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import dev.kafkait.topic.Topic.Location;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class BrokerTest {

    @TempDir
    Path dir;

    @Test
    void keepsTopicsSeparate() throws Exception {
        try (Broker broker = open()) {
            broker.createTopic("payments", 1);
            broker.createTopic("refunds", 1);

            assertEquals(new Location(0, 0), broker.topic("payments").append(null, bytes("paid")));
            assertEquals(new Location(0, 0), broker.topic("refunds").append(null, bytes("refunded")));

            assertArrayEquals(bytes("paid"), broker.topic("payments").read(0, 0));
            assertArrayEquals(bytes("refunded"), broker.topic("refunds").read(0, 0));
        }
    }

    @Test
    void findsTopicsAgainAfterReopening() throws Exception {
        Location saved;
        try (Broker broker = open()) {
            broker.createTopic("payments", 3);
            broker.createTopic("refunds-2026", 2);
            saved = broker.topic("payments").append(bytes("customer-42"), bytes("paid"));
        }

        try (Broker broker = open()) {
            assertEquals(Map.of("payments", 3, "refunds-2026", 2), broker.partitionCounts());
            assertArrayEquals(bytes("paid"), broker.topic("payments").read(saved.partition(), saved.offset()));
        }
    }

    @Test
    void rejectsBadRequests() throws Exception {
        try (Broker broker = open()) {
            broker.createTopic("payments", 3);

            assertThrows(IllegalArgumentException.class, () -> broker.createTopic("payments", 5));
            assertThrows(IllegalArgumentException.class, () -> broker.createTopic("big", Broker.MAX_PARTITIONS + 1));
            assertThrows(IllegalArgumentException.class, () -> broker.createTopic("../outside", 1));
            assertThrows(IllegalArgumentException.class, () -> broker.topic("unknown"));

            assertEquals(Map.of("payments", 3), broker.partitionCounts());
        }
    }

    @Test
    void ignoresAHalfCreatedTopicAndLetsYouCreateItAgain() throws Exception {
        // pretend a crash came after the first partition, before the topic file was saved
        Files.createDirectories(dir.resolve("payments-0"));

        try (Broker broker = open()) {
            assertEquals(Map.of(), broker.partitionCounts());
            broker.createTopic("payments", 3);
            assertEquals(Map.of("payments", 3), broker.partitionCounts());
        }
    }

    @Test
    void refusesADamagedTopicFile() throws Exception {
        Files.writeString(dir.resolve("payments.topic"), "three");

        assertThrows(IOException.class, this::open);
    }

    @Test
    void remembersWhereEachGroupStopped() throws Exception {
        try (Broker broker = open()) {
            broker.createTopic("payments", 1);
            for (int i = 0; i < 5; i++) broker.topic("payments").append(null, bytes("message-" + i));

            broker.commit("ledger", "payments", 0, 3);
            broker.commit("email", "payments", 0, 5);       // finished everything
        }

        try (Broker broker = open()) {
            assertEquals(3, broker.committed("ledger", "payments", 0));
            assertEquals(5, broker.committed("email", "payments", 0));
            assertEquals(0, broker.committed("new-group", "payments", 0));
        }
    }

    @Test
    void rejectsImpossibleCommits() throws Exception {
        try (Broker broker = open()) {
            broker.createTopic("payments", 1);
            broker.topic("payments").append(null, bytes("only one"));

            assertThrows(IllegalArgumentException.class, () -> broker.commit("ledger", "payments", 0, 2));
            assertThrows(IllegalArgumentException.class, () -> broker.commit("ledger", "payments", 0, -1));
            assertThrows(IllegalArgumentException.class, () -> broker.commit("ledger", "unknown", 0, 0));
            assertThrows(IndexOutOfBoundsException.class, () -> broker.commit("ledger", "payments", 1, 0));
            assertEquals(0, broker.committed("ledger", "payments", 0));
        }
    }

    @Test
    void refusesASecondBrokerInTheSameFolder() throws Exception {
        try (Broker broker = open()) {
            assertThrows(IOException.class, this::open);
        }
    }

    @Test
    void aGroupDoesNotSkipNewMessagesWhenOldOnesAreLost() throws Exception {
        try (Broker broker = open()) {
            broker.createTopic("payments", 1);
            for (int i = 0; i < 5; i++) broker.topic("payments").append(null, bytes("old"));
            broker.commit("ledger", "payments", 0, 5);
        }

        Files.delete(dir.resolve("payments-0/00000000000000000000.log"));

        try (Broker broker = open()) {
            assertEquals(0, broker.committed("ledger", "payments", 0));
        }
    }

    private Broker open() throws IOException {
        return new Broker(dir, 1000, 1000);
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }
}
