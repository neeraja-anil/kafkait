package dev.kafkait.log;

import java.nio.ByteBuffer;
import java.util.zip.CRC32C;

public final class Record {
    static final int HEADER_SIZE = 8;                  // 4 length + 4 checksum
    public static final int MAX_MESSAGE_SIZE = 1024 * 1024;

    private Record() {}

    public static ByteBuffer encode(byte[] message) {
        // 1. reject messages over MAX_MESSAGE_SIZE
        if (message.length > MAX_MESSAGE_SIZE) throw new IllegalArgumentException("Message too long");
        // 2. allocate HEADER_SIZE + message.length
        ByteBuffer buffer = ByteBuffer.allocate(HEADER_SIZE + message.length);
        // 3. put length, checksum, message
        buffer.putInt(message.length);
        buffer.putInt(checkSum(message));
        buffer.put(message);
        // 4. flip() so it is ready to read
        buffer.flip();

        return buffer;
    }

    public static byte[] decode(ByteBuffer buffer) {
        // 1. are there at least 8 bytes for the header?
        if(buffer.remaining() < HEADER_SIZE) throw new IllegalArgumentException("Incomplete Header");
        // 2. read length: is it between 0 and MAX_MESSAGE_SIZE?
        int length = buffer.getInt();
        int checksum = buffer.getInt();
        if(length<0 || length > MAX_MESSAGE_SIZE) throw new IllegalArgumentException("Invalid length");
        // 3. are there that many bytes left?
        if(buffer.remaining()< length) throw new IllegalArgumentException("Incomplete message");
        // 4. read the message, recompute the checksum, compare

        byte[] message = new byte[length];
        buffer.get(message);
        if(checksum != checkSum(message)) throw new IllegalArgumentException("Checksum mismatch");
        return message;
    }

    private static int checkSum(byte[] message) {
        CRC32C crc = new CRC32C();
        crc.update(message);
        return (int) crc.getValue();
    }
}
