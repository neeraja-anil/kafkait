package dev.kafkait.net;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.kafkait.topic.Broker;
import dev.kafkait.topic.Topic.Location;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(30)
class ServerTest {

    @TempDir
    Path dir;

    private Broker broker;
    private Server server;

    @BeforeEach
    void start() throws Exception {
        broker = new Broker(dir, 10_000, 1000);
        broker.createTopic("payments", 3);
        server = new Server(broker, 0);
    }

    @AfterEach
    void stop() throws Exception {
        server.close();
        broker.close();
    }

    @Test
    void repliesWithAnErrorAndKeepsTheConnection() throws Exception {
        try (RawClient client = new RawClient()) {
            assertError("Unknown request type 99", client.send((byte) 99, new byte[0]));
            assertError("The request is too short", client.send(Server.FETCH, new byte[3]));
            assertError("Invalid length: 1000", client.send(Server.PRODUCE, number(1000)));
            assertError("Invalid length: -2", client.send(Server.PRODUCE, number(-2)));
            assertError("A name is missing", client.send(Server.PRODUCE, number(-1)));

            assertEquals(Server.OK, client.send(Server.METADATA, new byte[0]).type());
        }
    }

    @Test
    void dropsAClientThatSendsABadSizeButServesOthers() throws Exception {
        try (RawClient bad = new RawClient(); Client good = connect()) {
            bad.out.writeInt(2_000_000_000);

            assertThrows(IOException.class, () -> Frame.readFrom(bad.in));
            assertEquals(Map.of("payments", 3), good.topics());
        }
    }

    @Test
    void fiftyClientsCanProduceAtOnceAndEachKeyStaysInOrder() throws Exception {
        int clients = 50;
        int messagesEach = 100;
        Map<Location, String> sent = new ConcurrentHashMap<>();
        CountDownLatch everyoneConnected = new CountDownLatch(clients);

        try (ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> results = new ArrayList<>();
            for (int c = 0; c < clients; c++) {
                String key = "client-" + c;
                results.add(threads.submit(() -> {
                    try (Client client = connect()) {
                        everyoneConnected.countDown();
                        everyoneConnected.await();
                        Location previous = null;
                        for (int m = 0; m < messagesEach; m++) {
                            String message = key + "-message-" + m;
                            Location saved = client.produce("payments", bytes(key), bytes(message));
                            sent.put(saved, message);

                            if (previous != null) {
                                assertEquals(previous.partition(), saved.partition());
                                assertTrue(saved.offset() > previous.offset());
                            }
                            previous = saved;
                        }
                    }
                    return null;
                }));
            }
            for (Future<?> result : results) result.get();
        }

        assertEquals(clients * messagesEach, sent.size());   // no place was used twice
        try (Client client = connect()) {
            for (Map.Entry<Location, String> entry : sent.entrySet()) {
                Location at = entry.getKey();
                byte[] message = client.fetch("payments", at.partition(), at.offset());
                assertEquals(entry.getValue(), new String(message, StandardCharsets.UTF_8));
            }
        }
    }

    @Test
    void closesWhileAClientIsConnected() throws Exception {
        try (Client client = connect()) {
            client.topics();

            server.close();

            assertThrows(IOException.class, client::topics);
        }
    }

    private Client connect() throws IOException {
        return new Client("localhost", server.port());
    }

    private static void assertError(String expected, Frame reply) {
        assertEquals(Server.ERROR, reply.type());
        assertEquals(expected, new String(reply.body(), StandardCharsets.UTF_8));
    }

    private static byte[] number(int number) {
        return ByteBuffer.allocate(Integer.BYTES).putInt(number).array();
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    /** Can send broken requests, which the real Client never does. */
    private class RawClient implements AutoCloseable {
        final Socket socket = new Socket(InetAddress.getLoopbackAddress(), server.port());
        final DataInputStream in = new DataInputStream(socket.getInputStream());
        final DataOutputStream out = new DataOutputStream(socket.getOutputStream());

        RawClient() throws IOException {}

        Frame send(byte type, byte[] body) throws IOException {
            new Frame(type, body).writeTo(out);
            return Frame.readFrom(in);
        }

        @Override
        public void close() throws IOException {
            socket.close();
        }
    }
}
