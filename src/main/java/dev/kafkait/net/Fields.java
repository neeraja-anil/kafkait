package dev.kafkait.net;

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/** Writes and reads values that can be any length: [length: 4][bytes]. A length of -1 means null. */
final class Fields {

    private Fields() {}

    static void writeBytes(DataOutputStream out, byte[] bytes) throws IOException {
        if (bytes == null) {
            out.writeInt(-1);
            return;
        }
        out.writeInt(bytes.length);
        out.write(bytes);
    }

    static byte[] readBytes(ByteBuffer in) {
        int length = in.getInt();
        if (length == -1) return null;
        if (length < 0 || length > in.remaining()) throw new IllegalArgumentException("Invalid length: " + length);

        byte[] bytes = new byte[length];
        in.get(bytes);
        return bytes;
    }

    static void writeText(DataOutputStream out, String text) throws IOException {
        writeBytes(out, text.getBytes(StandardCharsets.UTF_8));
    }

    static String readText(ByteBuffer in) {
        byte[] bytes = readBytes(in);
        if (bytes == null) throw new IllegalArgumentException("A name is missing");
        return new String(bytes, StandardCharsets.UTF_8);
    }
}
