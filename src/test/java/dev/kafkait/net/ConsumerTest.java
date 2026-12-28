package dev.kafkait.net;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.kafkait.net.Consumer.Message;
import dev.kafkait.topic.Broker;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(30)
class ConsumerTest {

    private static final long SESSION_TIMEOUT_MS = 500;

    @TempDir
    Path dir;

    private Broker broker;
    private Server server;
    private Client producer;

    @BeforeEach
    void start() throws Exception {
        broker = new Broker(dir, 10_000, 1000, SESSION_TIMEOUT_MS);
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
            await(() -> a.partitions().equals(List.of(0, 2)) && b.partitions().equals(List.of(1)));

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
                await(() -> a.partitions().equals(List.of(1)));
                assertEquals(List.of("message-1"), readAll(a));
            }

            await(() -> b.partitions().equals(List.of(0, 1, 2)));
            assertEquals(List.of("message-0", "message-2"), readAll(b).stream().sorted().toList());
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
    void aSlowMessageIsNotGivenToSomeoneElse() throws Exception {
        produce(1);
        try (Consumer a = join()) {
            Message slow = a.poll();
            try (Consumer b = join()) {
                // much longer than the server waits for a silent consumer
                long end = System.currentTimeMillis() + 3 * SESSION_TIMEOUT_MS;
                while (System.currentTimeMillis() < end) {
                    assertNull(b.poll());
                    Thread.sleep(10);
                }
                assertTrue(a.commit(slow));
                assertNull(b.poll());
            }
        }
    }

    @Test
    void aStuckConsumerLosesItsPartitionsAndCannotCommit() throws Exception {
        produce(1);
        try (Consumer a = join(200); Consumer b = join()) {
            await(() -> a.partitions().equals(List.of(0, 2)));
            Message stuck = a.poll();

            await(() -> b.partitions().equals(List.of(0, 1, 2)));       // a didn't poll again in time
            assertEquals(List.of("message-0"), readAll(b));
            assertFalse(a.commit(stuck));
            assertEquals(1, producer.progress("ledger", "payments", 0).next());

            await(() -> {
                a.poll();       // polling again brings it back into the group
                return a.partitions().equals(List.of(1));
            });
        }
    }

    @Test
    void pollFailsWhenTheServerIsGone() throws Exception {
        try (Consumer a = join(); Consumer b = join(); Consumer c = join(); Consumer d = join()) {
            await(() -> !c.partitions().isEmpty());
            server.close();
            // d has no partitions, so only its heartbeat can notice
            assertThrows(IOException.class, () -> await(() -> d.poll() != null));
        } catch (IOException e) {
            // they can't say goodbye to a server that is gone
        }
    }

    @Test
    void failsForAnUnknownTopic() {
        assertThrows(IOException.class, () -> new Consumer("localhost", server.port(), "unknown", "ledger"));
    }

    private Consumer join() throws IOException {
        return join(60_000);
    }

    private Consumer join(long maxPollIntervalMs) throws IOException {
        return new Consumer("localhost", server.port(), "payments", "ledger", maxPollIntervalMs, 20);
    }

    /** Partitions move in the background, so wait until they have arrived. */
    private static void await(Callable<Boolean> condition) throws Exception {
        long deadline = System.currentTimeMillis() + 5_000;
        while (!condition.call()) {
            if (System.currentTimeMillis() > deadline) throw new AssertionError("Waited too long");
            Thread.sleep(5);
        }
    }

    /** Without a key, messages go to partitions 0, 1, 2, 0, 1, 2 and so on. */
    private void produce(int count) throws IOException {
        for (int i = 0; i < count; i++) {
            producer.produce("payments", null, bytes("message-" + i));
        }
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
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
