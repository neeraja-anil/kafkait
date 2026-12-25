package dev.kafkait.log;

import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class RecordTest {

    @Test
    void encodesAndDecodesAMessage() {
        byte[] original = "hello".getBytes(StandardCharsets.UTF_8);

        ByteBuffer encoded = Record.encode(original);

        assertArrayEquals(original, Record.decode(encoded));
    }

    @Test
    void rejectsAChangedByte() {
        ByteBuffer encoded = Record.encode("hello".getBytes(StandardCharsets.UTF_8));
        encoded.put(8, (byte) 'x');   // "hello" becomes "xello"

        assertThrows(IllegalArgumentException.class, () -> Record.decode(encoded));
    }

    @Test
    void handlesAnEmptyMessage() {
        ByteBuffer encoded = Record.encode(new byte[0]);

        assertArrayEquals(new byte[0], Record.decode(encoded));
    }

    @Test
    void rejectsABadLength() {
        assertLengthRejected(2_000_000_000);
        assertLengthRejected(-1);
    }

    private static void assertLengthRejected(int badLength) {
        ByteBuffer encoded = Record.encode("hello".getBytes(StandardCharsets.UTF_8));
        encoded.putInt(0, badLength);   // the length starts at position 0

        IllegalArgumentException error =
                assertThrows(IllegalArgumentException.class, () -> Record.decode(encoded));
        assertTrue(error.getMessage().startsWith("Invalid length"), error.getMessage());
    }
}
