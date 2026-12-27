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

    private Broker open() throws IOException {
        return new Broker(dir, 1000, 1000);
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }
}
