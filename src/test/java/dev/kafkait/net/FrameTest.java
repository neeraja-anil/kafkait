package dev.kafkait.net;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import org.junit.jupiter.api.Test;

class FrameTest {

    @Test
    void writesSizeThenTypeThenBody() throws Exception {
        byte[] sent = write(new Frame((byte) 1, bytes("hi")));

        assertArrayEquals(new byte[] {0, 0, 0, 3, 1, 'h', 'i'}, sent);
    }

    @Test
    void readsFramesOneAfterAnother() throws Exception {
        ByteArrayOutputStream sent = new ByteArrayOutputStream();
        sent.write(write(new Frame((byte) 1, bytes("hello"))));
        sent.write(write(new Frame((byte) 2, new byte[0])));
        DataInputStream in = input(sent.toByteArray());

        Frame first = Frame.readFrom(in);
        assertEquals(1, first.type());
        assertArrayEquals(bytes("hello"), first.body());

        Frame second = Frame.readFrom(in);
        assertEquals(2, second.type());
        assertEquals(0, second.body().length);
    }

    @Test
    void rejectsABadSize() {
        for (int badSize : new int[] {-1, 0, Frame.MAX_SIZE + 1, 2_000_000_000}) {
            byte[] sent = ByteBuffer.allocate(5).putInt(badSize).array();

            IOException error = assertThrows(IOException.class, () -> Frame.readFrom(input(sent)));
            assertTrue(String.valueOf(error.getMessage()).startsWith("Invalid frame size"), error.toString());
        }
    }

    @Test
    void failsWhenTheFrameIsCutShort() throws Exception {
        byte[] sent = write(new Frame((byte) 1, bytes("hello")));
        byte[] cut = Arrays.copyOf(sent, sent.length - 2);

        assertThrows(EOFException.class, () -> Frame.readFrom(input(cut)));
    }

    private static byte[] write(Frame frame) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        frame.writeTo(new DataOutputStream(bytes));
        return bytes.toByteArray();
    }

    private static DataInputStream input(byte[] bytes) {
        return new DataInputStream(new ByteArrayInputStream(bytes));
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }
}
