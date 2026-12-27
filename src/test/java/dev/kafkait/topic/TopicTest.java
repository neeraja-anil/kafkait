package dev.kafkait.topic;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.kafkait.topic.Topic.Location;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TopicTest {

    @TempDir
    Path dir;

    @Test
    void keepsMessagesWithTheSameKeyInOrder() throws Exception {
        try (Topic topic = open(3)) {
            int partition = topic.append(bytes("customer-42"), bytes("message-0")).partition();
            long lastOffset = 0;

            for (int i = 1; i < 50; i++) {
                topic.append(bytes("customer-" + i), bytes("someone else"));
                Location saved = topic.append(bytes("customer-42"), bytes("message-" + i));

                assertEquals(partition, saved.partition());
                assertTrue(saved.offset() > lastOffset);
                assertArrayEquals(bytes("message-" + i), topic.read(partition, saved.offset()));
                lastOffset = saved.offset();
            }
        }
    }

    @Test
    void spreadsDifferentKeysOverAllPartitions() throws Exception {
        try (Topic topic = open(3)) {
            Set<Integer> used = new HashSet<>();
            for (int i = 0; i < 100; i++) {
                used.add(topic.append(bytes("customer-" + i), bytes("hello")).partition());
            }
            assertEquals(Set.of(0, 1, 2), used);
        }
    }

    @Test
    void takesTurnsWithoutAKey() throws Exception {
        try (Topic topic = open(3)) {
            assertEquals(new Location(0, 0), topic.append(null, bytes("a")));
            assertEquals(new Location(1, 0), topic.append(null, bytes("b")));
            assertEquals(new Location(2, 0), topic.append(null, bytes("c")));
            assertEquals(new Location(0, 1), topic.append(null, bytes("d")));
        }
    }

    @Test
    void aKeyKeepsItsPartitionAfterReopening() throws Exception {
        Location before;
        try (Topic topic = open(3)) {
            before = topic.append(bytes("customer-42"), bytes("first"));
        }

        try (Topic topic = open(3)) {
            assertArrayEquals(bytes("first"), topic.read(before.partition(), before.offset()));
            assertEquals(new Location(before.partition(), before.offset() + 1),
                    topic.append(bytes("customer-42"), bytes("second")));
        }
        assertTrue(Files.isDirectory(dir.resolve("payments-0")));
    }

    @Test
    void rejectsBadInput() throws Exception {
        for (String name : new String[] {"", "../secrets", "a/b", "a b"}) {
            assertThrows(IllegalArgumentException.class, () -> new Topic(dir, name, 1, 1000, 1000));
        }
        assertThrows(IllegalArgumentException.class, () -> open(0));

        try (Topic topic = open(2)) {
            assertThrows(IndexOutOfBoundsException.class, () -> topic.read(2, 0));
            assertThrows(IndexOutOfBoundsException.class, () -> topic.read(-1, 0));
        }
    }

    private Topic open(int partitions) throws IOException {
        return new Topic(dir, "payments", partitions, 1000, 1000);
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }
}
