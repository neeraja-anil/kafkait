package dev.kafkait.log;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

public class LogTest {

    @TempDir
    Path dir;

    @Test
    void startsANewFileWhenTheCurrentOneIsFull() throws Exception {
        try (Log log = new Log(dir, 30)) {
            assertEquals(0, log.append(bytes("hello")));   // 13 bytes
            assertEquals(1, log.append(bytes("hi")));      // 23 bytes
            assertEquals(2, log.append(bytes("bye")));     // would be 34, so new file

            assertEquals(23, Files.size(dir.resolve("00000000000000000000.log")));
            assertEquals(11, Files.size(dir.resolve("00000000000000000002.log")));

            assertArrayEquals(bytes("hello"), log.read(0));
            assertArrayEquals(bytes("hi"), log.read(1));
            assertArrayEquals(bytes("bye"), log.read(2));
            assertThrows(IndexOutOfBoundsException.class, () -> log.read(3));
            assertThrows(IndexOutOfBoundsException.class, () -> log.read(-1));
        }
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }
}
