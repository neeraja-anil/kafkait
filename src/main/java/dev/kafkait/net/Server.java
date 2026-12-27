package dev.kafkait.net;

import dev.kafkait.log.Log;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/** Lets other programs use a Log over the network. The caller still owns the Log and closes it. */
public final class Server implements AutoCloseable {

    // request types
    static final byte PRODUCE = 1;
    static final byte FETCH = 2;

    // reply statuses
    static final byte OK = 0;
    static final byte ERROR = 1;

    private final Log log;
    private final ServerSocket serverSocket;
    private final Thread acceptThread;
    private final ExecutorService clientThreads = Executors.newVirtualThreadPerTaskExecutor();
    private final Set<Socket> clients = ConcurrentHashMap.newKeySet();

    /** Use port 0 to let the OS pick a free one. */
    public Server(Log log, int port) throws IOException {
        this.log = log;
        // there is no login yet, so only accept connections from this computer
        this.serverSocket = new ServerSocket(port, 50, InetAddress.getLoopbackAddress());
        this.acceptThread = Thread.ofPlatform().name("kafkait-accept").start(this::acceptClients);
    }

    public int port() {
        return serverSocket.getLocalPort();
    }

    // loop 1: wait for clients, and give each one its own thread
    private void acceptClients() {
        while (!serverSocket.isClosed()) {
            try {
                Socket client = serverSocket.accept();
                clients.add(client);
                clientThreads.submit(() -> serve(client));
            } catch (IOException e) {
                if (!serverSocket.isClosed()) System.err.println("Could not accept a client: " + e);
            }
        }
    }

    // loop 2: read a request, send a reply, repeat until the client leaves
    private void serve(Socket client) {
        try (client;
             DataInputStream in = new DataInputStream(new BufferedInputStream(client.getInputStream()));
             DataOutputStream out = new DataOutputStream(new BufferedOutputStream(client.getOutputStream()))) {
            client.setTcpNoDelay(true);
            while (true) {
                Frame request = Frame.readFrom(in);
                reply(request).writeTo(out);
            }
        } catch (IOException e) {
            // the client left, or sent a broken frame: either way, this connection is over
        } finally {
            clients.remove(client);
        }
    }

    private Frame reply(Frame request) {
        try {
            return switch (request.type()) {
                case PRODUCE -> {
                    long offset = log.append(request.body());
                    yield new Frame(OK, ByteBuffer.allocate(Long.BYTES).putLong(offset).array());
                }
                case FETCH -> {
                    if (request.body().length != Long.BYTES) yield error("FETCH needs an 8-byte offset");
                    long offset = ByteBuffer.wrap(request.body()).getLong();
                    yield new Frame(OK, log.read(offset));
                }
                default -> error("Unknown request type " + request.type());
            };
        } catch (IOException | IllegalArgumentException | IndexOutOfBoundsException e) {
            return error(String.valueOf(e.getMessage()));
        }
    }

    private static Frame error(String message) {
        return new Frame(ERROR, message.getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public void close() throws IOException {
        serverSocket.close();                   // no new clients
        try {
            acceptThread.join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        for (Socket client : clients) {
            client.close();                     // wakes up threads waiting for a request
        }
        clientThreads.close();                  // wait until they have all finished
    }
}
