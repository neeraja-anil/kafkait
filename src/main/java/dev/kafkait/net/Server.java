package dev.kafkait.net;

import dev.kafkait.group.StaleMemberException;
import dev.kafkait.topic.Broker;
import dev.kafkait.topic.Topic.Location;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/** Lets other programs use a Broker over the network. The caller still owns the Broker and closes it. */
public final class Server implements AutoCloseable {

    // request types
    static final byte PRODUCE = 1;
    static final byte FETCH = 2;
    static final byte CREATE_TOPIC = 3;
    static final byte METADATA = 4;
    static final byte COMMIT = 5;
    static final byte PROGRESS = 6;
    static final byte JOIN_GROUP = 7;
    static final byte HEARTBEAT = 8;
    static final byte LEAVE_GROUP = 9;

    // reply statuses
    static final byte OK = 0;
    static final byte ERROR = 1;
    static final byte STALE_MEMBER = 2;       // the consumer should join its group again

    private final Broker broker;
    private final ServerSocket serverSocket;
    private final Thread acceptThread;
    private final ExecutorService clientThreads = Executors.newVirtualThreadPerTaskExecutor();
    private final Set<Socket> clients = ConcurrentHashMap.newKeySet();

    /** Use port 0 to let the OS pick a free one. */
    public Server(Broker broker, int port) throws IOException {
        this.broker = broker;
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
        ByteBuffer in = ByteBuffer.wrap(request.body());
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(body);
        try {
            switch (request.type()) {
                case PRODUCE -> produce(in, out);
                case FETCH -> fetch(in, out);
                case CREATE_TOPIC -> createTopic(in);
                case METADATA -> metadata(out);
                case COMMIT -> commit(in);
                case PROGRESS -> progress(in, out);
                case JOIN_GROUP -> joinGroup(in, out);
                case HEARTBEAT -> heartbeat(in, out);
                case LEAVE_GROUP -> leaveGroup(in);
                default -> throw new IllegalArgumentException("Unknown request type " + request.type());
            }
            return new Frame(OK, body.toByteArray());
        } catch (StaleMemberException e) {
            return new Frame(STALE_MEMBER, e.getMessage().getBytes(StandardCharsets.UTF_8));
        } catch (BufferUnderflowException e) {
            return error("The request is too short");
        } catch (IOException | IllegalArgumentException | IndexOutOfBoundsException e) {
            return error(String.valueOf(e.getMessage()));
        }
    }

    // [topic][key][message] -> [partition: 4][offset: 8]
    private void produce(ByteBuffer in, DataOutputStream out) throws IOException {
        String topic = Fields.readText(in);
        byte[] key = Fields.readBytes(in);
        byte[] message = Fields.readBytes(in);
        if (message == null) throw new IllegalArgumentException("The message is missing");

        Location saved = broker.topic(topic).append(key, message);
        out.writeInt(saved.partition());
        out.writeLong(saved.offset());
    }

    // [topic][partition: 4][offset: 8] -> the message
    private void fetch(ByteBuffer in, DataOutputStream out) throws IOException {
        String topic = Fields.readText(in);
        int partition = in.getInt();
        long offset = in.getLong();
        out.write(broker.topic(topic).read(partition, offset));
    }

    // [topic][partition count: 4] -> nothing
    private void createTopic(ByteBuffer in) throws IOException {
        String topic = Fields.readText(in);
        int partitionCount = in.getInt();
        broker.createTopic(topic, partitionCount);
    }

    // nothing -> [topic][partition count: 4], repeated for every topic
    private void metadata(DataOutputStream out) throws IOException {
        for (Map.Entry<String, Integer> topic : broker.partitionCounts().entrySet()) {
            Fields.writeText(out, topic.getKey());
            out.writeInt(topic.getValue());
        }
    }

    // [group][topic][member id, or null][partition: 4][next offset: 8] -> nothing
    private void commit(ByteBuffer in) throws IOException {
        String group = Fields.readText(in);
        String topic = Fields.readText(in);
        byte[] memberId = Fields.readBytes(in);
        int partition = in.getInt();
        long nextOffset = in.getLong();
        broker.commit(group, topic, memberId == null ? null : new String(memberId, StandardCharsets.UTF_8),
                partition, nextOffset);
    }

    // [group][topic][partition: 4] -> [next offset for this group: 8][end of the partition: 8]
    private void progress(ByteBuffer in, DataOutputStream out) throws IOException {
        String group = Fields.readText(in);
        String topic = Fields.readText(in);
        int partition = in.getInt();
        out.writeLong(broker.committed(group, topic, partition));
        out.writeLong(broker.topic(topic).nextOffset(partition));
    }

    // [group][topic] -> [member id]
    private void joinGroup(ByteBuffer in, DataOutputStream out) throws IOException {
        String group = Fields.readText(in);
        String topic = Fields.readText(in);
        Fields.writeText(out, broker.joinGroup(group, topic));
    }

    // [group][topic][member id][partitions in use: 4 each] -> [partitions to use from now on: 4 each]
    private void heartbeat(ByteBuffer in, DataOutputStream out) throws IOException {
        String group = Fields.readText(in);
        String topic = Fields.readText(in);
        String memberId = Fields.readText(in);
        List<Integer> inUse = new ArrayList<>();
        while (in.hasRemaining()) inUse.add(in.getInt());
        for (int partition : broker.heartbeat(group, topic, memberId, inUse)) {
            out.writeInt(partition);
        }
    }

    // [group][topic][member id] -> nothing
    private void leaveGroup(ByteBuffer in) {
        String group = Fields.readText(in);
        String topic = Fields.readText(in);
        String memberId = Fields.readText(in);
        broker.leaveGroup(group, topic, memberId);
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
