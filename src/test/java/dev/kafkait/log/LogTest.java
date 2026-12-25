package dev.kafkait.log;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class LogTest {

    @TempDir
    Path dir;

    @Test
    void appendReturnsIncreasingOffsets() throws Exception {
        Path file = dir.resolve("test.log");

        try (Log log = new Log(file)) {
            assertEquals(0, log.append(bytes("hello")));
            assertEquals(1, log.append(bytes("hi")));
            assertEquals(2, log.append(bytes("bye")));
        }

        assertEquals(34, Files.size(file));   // 13 + 10 + 11
    }

    @Test
    void readsMessagesBackByOffset() throws Exception {
        try (Log log = new Log(dir.resolve("test.log"))) {
            log.append(bytes("hello"));
            log.append(bytes("hi"));
            log.append(bytes("bye"));

            assertArrayEquals(bytes("hi"), log.read(1));
            assertArrayEquals(bytes("bye"), log.read(2));
            assertArrayEquals(bytes("hello"), log.read(0));
            assertThrows(IndexOutOfBoundsException.class, () -> log.read(3));
            assertThrows(IndexOutOfBoundsException.class, () -> log.read(-1));
        }
    }

    @Test
    void keepsMessagesAfterReopening() throws Exception {
        Path file = dir.resolve("test.log");

        try (Log log = new Log(file)) {
            log.append(bytes("hello"));
            log.append(bytes("hi"));
        }

        try (Log log = new Log(file)) {
            assertArrayEquals(bytes("hello"), log.read(0));
            assertEquals(2, log.append(bytes("bye")));
            assertArrayEquals(bytes("hi"), log.read(1));
            assertArrayEquals(bytes("bye"), log.read(2));
        }
    }

    @Test
    void keepsTenThousandMessagesAfterReopening() throws Exception {
        Path file = dir.resolve("test.log");
        int count = 10_000;

        try (Log log = new Log(file)) {
            for (int i = 0; i < count; i++) {
                log.append(bytes("message-" + i));
            }
        }

        try (Log log = new Log(file)) {
            for (int i = 0; i < count; i++) {
                assertArrayEquals(bytes("message-" + i), log.read(i));
            }
        }
    }

    @Test
    void acceptsTheLargestMessageButNothingBigger() throws Exception {
        byte[] largest = new byte[Record.MAX_MESSAGE_SIZE];
        largest[largest.length - 1] = 1;   // so we notice if the end goes missing

        try (Log log = new Log(dir.resolve("test.log"))) {
            log.append(largest);

            assertArrayEquals(largest, log.read(0));
            assertThrows(IllegalArgumentException.class,
                    () -> log.append(new byte[Record.MAX_MESSAGE_SIZE + 1]));

            // the rejected message must not use up an offset
            assertEquals(1, log.append(bytes("next")));
        }
    }

    @Test
    void detectsAMessageDamagedOnDisk() throws Exception {
        Path file = dir.resolve("test.log");
        try (Log log = new Log(file)) {
            log.append(bytes("hello"));
            log.append(bytes("hi"));
        }

        try (FileChannel channel = FileChannel.open(file, StandardOpenOption.WRITE)) {
            channel.write(ByteBuffer.wrap(bytes("x")), Record.HEADER_SIZE);   // "hello" becomes "xello"
        }

        try (Log log = new Log(file)) {
            IllegalArgumentException error =
                    assertThrows(IllegalArgumentException.class, () -> log.read(0));
            assertEquals("Checksum mismatch", error.getMessage());

            // the other message is still fine
            assertArrayEquals(bytes("hi"), log.read(1));
        }
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }
}
