package dev.kafkait.net;

import dev.kafkait.group.StaleMemberException;
import dev.kafkait.topic.Topic.Location;
import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.locks.ReentrantLock;

/** Talks to a Kafkait server. */
public final class Client implements AutoCloseable {

    private final Socket socket;
    private final DataInputStream in;
    private final DataOutputStream out;

    // One request at a time, so each reply goes to the thread that asked for it.
    // Not synchronized: on Java 21, a virtual thread that waits for the network inside
    // synchronized blocks a real thread, and enough of them can freeze the whole program.
    private final ReentrantLock lock = new ReentrantLock();

    public Client(String host, int port) throws IOException {
        socket = new Socket(host, port);
        socket.setTcpNoDelay(true);
        in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
        out = new DataOutputStream(socket.getOutputStream());
    }

    public void createTopic(String topic, int partitionCount) throws IOException {
        send(Server.CREATE_TOPIC, body -> {
            Fields.writeText(body, topic);
            body.writeInt(partitionCount);
        });
    }

    /** Every topic name with its number of partitions. */
    public Map<String, Integer> topics() throws IOException {
        ByteBuffer reply = send(Server.METADATA, body -> {});
        Map<String, Integer> topics = new TreeMap<>();
        while (reply.hasRemaining()) {
            topics.put(Fields.readText(reply), reply.getInt());
        }
        return topics;
    }

    /** Saves a message. Messages with the same key stay in order. The key can be null. */
    public Location produce(String topic, byte[] key, byte[] message) throws IOException {
        ByteBuffer reply = send(Server.PRODUCE, body -> {
            Fields.writeText(body, topic);
            Fields.writeBytes(body, key);
            Fields.writeBytes(body, message);
        });
        return new Location(reply.getInt(), reply.getLong());
    }

    public byte[] fetch(String topic, int partition, long offset) throws IOException {
        return send(Server.FETCH, body -> {
            Fields.writeText(body, topic);
            body.writeInt(partition);
            body.writeLong(offset);
        }).array();
    }

    /**
     * Sets the offset this group should read next. After finishing message 6, commit 7.
     * This only works while the group has no consumers. A Consumer has its own commit method.
     */
    public void commit(String group, String topic, int partition, long nextOffset) throws IOException {
        commit(group, topic, null, partition, nextOffset);
    }

    void commit(String group, String topic, String memberId, int partition, long nextOffset) throws IOException {
        send(Server.COMMIT, body -> {
            Fields.writeText(body, group);
            Fields.writeText(body, topic);
            Fields.writeBytes(body, memberId == null ? null : memberId.getBytes(StandardCharsets.UTF_8));
            body.writeInt(partition);
            body.writeLong(nextOffset);
        });
    }

    /** The offset a group reads next, and where the partition ends. If they are equal, it has read everything. */
    public record Progress(long next, long end) {}

    public Progress progress(String group, String topic, int partition) throws IOException {
        ByteBuffer reply = send(Server.PROGRESS, body -> {
            Fields.writeText(body, group);
            Fields.writeText(body, topic);
            body.writeInt(partition);
        });
        return new Progress(reply.getLong(), reply.getLong());
    }

    // Consumer uses these three, so that nobody has to send heartbeats by hand

    String joinGroup(String group, String topic) throws IOException {
        return Fields.readText(send(Server.JOIN_GROUP, body -> {
            Fields.writeText(body, group);
            Fields.writeText(body, topic);
        }));
    }

    List<Integer> heartbeat(String group, String topic, String memberId, List<Integer> inUse) throws IOException {
        ByteBuffer reply = send(Server.HEARTBEAT, body -> {
            Fields.writeText(body, group);
            Fields.writeText(body, topic);
            Fields.writeText(body, memberId);
            for (int partition : inUse) body.writeInt(partition);
        });
        List<Integer> partitions = new ArrayList<>();
        while (reply.hasRemaining()) partitions.add(reply.getInt());
        return partitions;
    }

    void leaveGroup(String group, String topic, String memberId) throws IOException {
        send(Server.LEAVE_GROUP, body -> {
            Fields.writeText(body, group);
            Fields.writeText(body, topic);
            Fields.writeText(body, memberId);
        });
    }

    private interface BodyWriter {
        void writeTo(DataOutputStream body) throws IOException;
    }

    private ByteBuffer send(byte type, BodyWriter writer) throws IOException {
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        writer.writeTo(new DataOutputStream(body));

        Frame reply;
        lock.lock();
        try {
            new Frame(type, body.toByteArray()).writeTo(out);
            reply = Frame.readFrom(in);
        } finally {
            lock.unlock();
        }

        if (reply.type() != Server.OK) {
            String error = new String(reply.body(), StandardCharsets.UTF_8);
            if (reply.type() == Server.STALE_MEMBER) throw new StaleMemberException(error);
            throw new IOException(error);
        }
        return ByteBuffer.wrap(reply.body());
    }

    @Override
    public void close() throws IOException {
        socket.close();
    }
}
