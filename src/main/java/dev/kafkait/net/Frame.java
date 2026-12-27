package dev.kafkait.net;

import dev.kafkait.log.Record;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;

/** One request or reply: [size: 4][type: 1][body]. In a reply, the type is the status. */
record Frame(byte type, byte[] body) {

    // the largest message, plus 64 KB for the topic name and key
    static final int MAX_SIZE = Record.MAX_MESSAGE_SIZE + 64 * 1024;

    void writeTo(DataOutputStream out) throws IOException {
        if (body.length >= MAX_SIZE) throw new IOException("Too large to send: " + body.length + " bytes");

        // send everything in one write: TCP can delay small separate pieces by about 40 ms
        ByteBuffer frame = ByteBuffer.allocate(Integer.BYTES + 1 + body.length);
        frame.putInt(1 + body.length);
        frame.put(type);
        frame.put(body);
        out.write(frame.array());
        out.flush();
    }

    static Frame readFrom(DataInputStream in) throws IOException {
        // check the size before creating an array for it
        int size = in.readInt();
        if (size < 1 || size > MAX_SIZE) throw new IOException("Invalid frame size: " + size);

        byte type = in.readByte();
        byte[] body = new byte[size - 1];   // the size includes the type
        in.readFully(body);                 // wait until every byte has arrived
        return new Frame(type, body);
    }
}
