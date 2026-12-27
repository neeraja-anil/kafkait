package dev.kafkait.net;

import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/** Talks to a Kafkait server. */
public final class Client implements AutoCloseable {

    private final Socket socket;
    private final DataInputStream in;
    private final DataOutputStream out;

    public Client(String host, int port) throws IOException {
        socket = new Socket(host, port);
        socket.setTcpNoDelay(true);
        in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
        out = new DataOutputStream(socket.getOutputStream());
    }

    /** Saves a message and returns its offset. */
    public long produce(byte[] message) throws IOException {
        return ByteBuffer.wrap(send(Server.PRODUCE, message)).getLong();
    }

    /** Returns the message at this offset. */
    public byte[] fetch(long offset) throws IOException {
        return send(Server.FETCH, ByteBuffer.allocate(Long.BYTES).putLong(offset).array());
    }

    // synchronized, so each reply goes to the thread that sent the request
    private synchronized byte[] send(byte type, byte[] body) throws IOException {
        new Frame(type, body).writeTo(out);
        Frame reply = Frame.readFrom(in);

        if (reply.type() != Server.OK) {
            throw new IOException(new String(reply.body(), StandardCharsets.UTF_8));
        }
        return reply.body();
    }

    @Override
    public void close() throws IOException {
        socket.close();
    }
}
