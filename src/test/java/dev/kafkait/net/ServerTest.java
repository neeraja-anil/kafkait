package dev.kafkait.net;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import dev.kafkait.log.Log;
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

    private Log log;
    private Server server;

    @BeforeEach
    void start() throws Exception {
        log = new Log(dir, 10_000, 1000);
        server = new Server(log, 0);
    }

    @AfterEach
    void stop() throws Exception {
        server.close();
        log.close();
    }

    @Test
    void savesAndReturnsMessages() throws Exception {
        try (TestClient client = new TestClient()) {
            assertEquals(0, client.produce("hello"));
            assertEquals(1, client.produce("hi"));

            assertEquals("hi", client.fetch(1));
            assertEquals("hello", client.fetch(0));
        }
    }

    @Test
    void repliesWithAnErrorAndKeepsTheConnection() throws Exception {
        try (TestClient client = new TestClient()) {
            assertError("No message at offset 99", client.send(Server.FETCH, offset(99)));
            assertError("FETCH needs an 8-byte offset", client.send(Server.FETCH, new byte[3]));
            assertError("Unknown request type 7", client.send((byte) 7, new byte[0]));

            assertEquals(0, client.produce("still works"));
        }
    }

    @Test
    void dropsAClientThatSendsABadSizeButServesOthers() throws Exception {
        try (TestClient bad = new TestClient(); TestClient good = new TestClient()) {
            bad.out.writeInt(2_000_000_000);
            bad.out.flush();

            assertThrows(IOException.class, () -> Frame.readFrom(bad.in));
            assertEquals(0, good.produce("hello"));
        }
    }

    @Test
    void fiftyClientsCanProduceAtOnce() throws Exception {
        int clients = 50;
        int messagesEach = 100;
        Map<Long, String> sent = new ConcurrentHashMap<>();
        CountDownLatch everyoneConnected = new CountDownLatch(clients);

        try (ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> results = new ArrayList<>();
            for (int c = 0; c < clients; c++) {
                String name = "client-" + c;
                results.add(threads.submit(() -> {
                    try (TestClient client = new TestClient()) {
                        everyoneConnected.countDown();
                        everyoneConnected.await();
                        for (int m = 0; m < messagesEach; m++) {
                            String message = name + "-message-" + m;
                            sent.put(client.produce(message), message);
                        }
                    }
                    return null;
                }));
            }
            for (Future<?> result : results) result.get();
        }

        assertEquals(clients * messagesEach, sent.size());   // no offset was given out twice
        try (TestClient client = new TestClient()) {
            for (Map.Entry<Long, String> entry : sent.entrySet()) {
                assertEquals(entry.getValue(), client.fetch(entry.getKey()));
            }
        }
    }

    @Test
    void closesWhileAClientIsConnected() throws Exception {
        try (TestClient client = new TestClient()) {
            client.produce("hello");

            server.close();

            assertThrows(IOException.class, () -> client.produce("too late"));
        }
    }

    private static void assertError(String expected, Frame reply) {
        assertEquals(Server.ERROR, reply.type());
        assertEquals(expected, new String(reply.body(), StandardCharsets.UTF_8));
    }

    private static byte[] offset(long offset) {
        return ByteBuffer.allocate(Long.BYTES).putLong(offset).array();
    }

    private class TestClient implements AutoCloseable {
        final Socket socket = new Socket(InetAddress.getLoopbackAddress(), server.port());
        final DataInputStream in = new DataInputStream(socket.getInputStream());
        final DataOutputStream out = new DataOutputStream(socket.getOutputStream());

        TestClient() throws IOException {}

        Frame send(byte type, byte[] body) throws IOException {
            new Frame(type, body).writeTo(out);
            return Frame.readFrom(in);
        }

        long produce(String message) throws IOException {
            Frame reply = send(Server.PRODUCE, message.getBytes(StandardCharsets.UTF_8));
            assertEquals(Server.OK, reply.type());
            return ByteBuffer.wrap(reply.body()).getLong();
        }

        String fetch(long offset) throws IOException {
            Frame reply = send(Server.FETCH, offset(offset));
            assertEquals(Server.OK, reply.type());
            return new String(reply.body(), StandardCharsets.UTF_8);
        }

        @Override
        public void close() throws IOException {
            socket.close();
        }
    }
}
