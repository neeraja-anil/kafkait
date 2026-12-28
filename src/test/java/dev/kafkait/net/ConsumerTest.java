package dev.kafkait.net;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import dev.kafkait.net.Consumer.Message;
import dev.kafkait.topic.Broker;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(30)
class ConsumerTest {

    @TempDir
    Path dir;

    private Broker broker;
    private Server server;
    private Client producer;

    @BeforeEach
    void start() throws Exception {
        broker = new Broker(dir, 10_000, 1000);
        broker.createTopic("payments", 3);
        server = new Server(broker, 0);
        producer = new Client("localhost", server.port());
    }

    @AfterEach
    void stop() throws Exception {
        producer.close();
        server.close();
        broker.close();
    }

    @Test
    void twoConsumersShareTheMessages() throws Exception {
        try (Consumer a = join(); Consumer b = join()) {
            a.poll();                                   // a hears about b
            assertEquals(List.of(0, 2), a.partitions());
            assertEquals(List.of(1), b.partitions());

            produce(30);
            List<String> byA = readAll(a);
            List<String> byB = readAll(b);

            assertEquals(20, byA.size());
            assertEquals(10, byB.size());
            byA.addAll(byB);
            assertEquals(30, byA.stream().distinct().count());
        }
    }

    @Test
    void continuesAfterTheLastCommitWhenAConsumerLeaves() throws Exception {
        produce(3);
        try (Consumer b = join()) {
            try (Consumer a = join()) {
                b.poll();
                assertEquals(List.of(1), a.partitions());
                assertEquals(List.of("message-1"), readAll(a));
            }

            assertEquals(List.of("message-0", "message-2"), readAll(b).stream().sorted().toList());
            assertEquals(List.of(0, 1, 2), b.partitions());
        }
    }

    @Test
    void repeatsAMessageUntilItIsCommitted() throws Exception {
        produce(1);
        try (Consumer consumer = join()) {
            Message first = consumer.poll();
            assertEquals(first.offset(), consumer.poll().offset());

            consumer.commit(first);
            assertNull(consumer.poll());
        }
    }

    @Test
    void failsForAnUnknownTopic() {
        assertThrows(IOException.class, () -> new Consumer("localhost", server.port(), "unknown", "ledger"));
    }

    private Consumer join() throws IOException {
        return new Consumer("localhost", server.port(), "payments", "ledger", 0);    // heartbeat on every poll
    }

    /** Without a key, messages go to partitions 0, 1, 2, 0, 1, 2 and so on. */
    private void produce(int count) throws IOException {
        for (int i = 0; i < count; i++) {
            producer.produce("payments", null, ("message-" + i).getBytes(StandardCharsets.UTF_8));
        }
    }

    private static List<String> readAll(Consumer consumer) throws IOException {
        List<String> values = new ArrayList<>();
        Message message;
        while ((message = consumer.poll()) != null) {
            values.add(new String(message.value(), StandardCharsets.UTF_8));
            consumer.commit(message);
        }
        return values;
    }
}
