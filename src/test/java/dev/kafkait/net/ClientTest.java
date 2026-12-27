package dev.kafkait.net;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import dev.kafkait.log.Record;
import dev.kafkait.topic.Broker;
import dev.kafkait.topic.Topic.Location;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;

@Timeout(30)
class ClientTest {

    @TempDir
    Path dir;

    @Test
    void producesAndFetches() throws Exception {
        byte[] largest = new byte[Record.MAX_MESSAGE_SIZE];
        largest[largest.length - 1] = 1;

        try (Broker broker = new Broker(dir, 10_000, 1000);
             Server server = new Server(broker, 0);
             Client client = new Client("localhost", server.port())) {
            assertEquals(Map.of(), client.topics());
            client.createTopic("payments", 1);
            client.createTopic("refunds", 2);
            assertEquals(Map.of("payments", 1, "refunds", 2), client.topics());

            assertEquals(new Location(0, 0), client.produce("payments", bytes("customer-42"), bytes("₹500 paid")));
            assertEquals(new Location(0, 1), client.produce("payments", null, largest));
            assertArrayEquals(bytes("₹500 paid"), client.fetch("payments", 0, 0));
            assertArrayEquals(largest, client.fetch("payments", 0, 1));

            assertError("Message too long", () -> client.produce("payments", null, new byte[largest.length + 1]));
            assertError("No message at offset 2", () -> client.fetch("payments", 0, 2));
            assertError("No partition 1", () -> client.fetch("payments", 1, 0));
            assertError("No topic named unknown", () -> client.fetch("unknown", 0, 0));
            assertError("Topic already exists: payments", () -> client.createTopic("payments", 3));
            assertArrayEquals(bytes("₹500 paid"), client.fetch("payments", 0, 0));   // still connected
        }
    }

    private static void assertError(String expected, Executable request) {
        assertEquals(expected, assertThrows(IOException.class, request).getMessage());
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }
}
