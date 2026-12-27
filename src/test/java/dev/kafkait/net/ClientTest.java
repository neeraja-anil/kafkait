package dev.kafkait.net;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import dev.kafkait.log.Log;
import dev.kafkait.log.Record;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(30)
class ClientTest {

    @TempDir
    Path dir;

    @Test
    void producesAndFetches() throws Exception {
        byte[] largest = new byte[Record.MAX_MESSAGE_SIZE];
        largest[largest.length - 1] = 1;

        try (Log log = new Log(dir, 10_000, 1000);
             Server server = new Server(log, 0);
             Client client = new Client("localhost", server.port())) {
            assertEquals(0, client.produce(bytes("₹500 paid")));
            assertEquals(1, client.produce(largest));

            assertArrayEquals(bytes("₹500 paid"), client.fetch(0));
            assertArrayEquals(largest, client.fetch(1));

            IOException error = assertThrows(IOException.class, () -> client.fetch(2));
            assertEquals("No message at offset 2", error.getMessage());
            assertArrayEquals(bytes("₹500 paid"), client.fetch(0));   // still connected
        }
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }
}
