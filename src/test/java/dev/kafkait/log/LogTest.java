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
        try (Log log = new Log(dir, 30, 1000)) {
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

    @Test
    void continuesInTheLastFileAfterReopening() throws Exception {
        try (Log log = new Log(dir, 30, 1000)) {
            log.append(bytes("hello"));   // file 0
            log.append(bytes("hi"));      // file 0
            log.append(bytes("bye"));     // file 2
            log.append(bytes("ok"));      // file 2
            log.append(bytes("hey"));     // file 4
        }

        try (Log log = new Log(dir, 30, 1000)) {
            assertArrayEquals(bytes("hello"), log.read(0));
            assertArrayEquals(bytes("ok"), log.read(3));
            assertArrayEquals(bytes("hey"), log.read(4));

            assertEquals(5, log.append(bytes("yo")));
            assertArrayEquals(bytes("yo"), log.read(5));
            assertEquals(21, Files.size(dir.resolve("00000000000000000004.log")));
        }
    }

    @Test
    void worksWhenSyncingEveryWrite() throws Exception {
        try (Log log = new Log(dir, 30, 0)) {
            assertEquals(0, log.append(bytes("hello")));
            assertEquals(1, log.append(bytes("hi")));
            assertEquals(2, log.append(bytes("bye")));   // goes to a second file
        }

        try (Log log = new Log(dir, 30, 0)) {
            assertArrayEquals(bytes("hello"), log.read(0));
            assertArrayEquals(bytes("hi"), log.read(1));
            assertArrayEquals(bytes("bye"), log.read(2));
        }
    }

    @Test
    void timerSyncsNewMessages() throws Exception {
        try (Log log = new Log(dir, 1000, 10)) {
            log.append(bytes("hello"));

            long deadline = System.currentTimeMillis() + 5_000;
            while (log.hasUnsyncedData() && System.currentTimeMillis() < deadline) {
                Thread.sleep(5);
            }
            assertFalse(log.hasUnsyncedData());
        }
    }

    @Test
    void messagesStayUnsyncedUntilTheTimerRuns() throws Exception {
        try (Log log = new Log(dir, 1000, 60_000)) {
            log.append(bytes("hello"));

            assertTrue(log.hasUnsyncedData());
        }
    }

    @Test
    void refusesToOpenTheSameFolderTwice() throws Exception {
        try (Log log = new Log(dir, 1000, 1000)) {
            assertThrows(java.io.IOException.class, () -> new Log(dir, 1000, 1000));
            assertEquals(0, log.append(bytes("still works")));
        }

        new Log(dir, 1000, 1000).close();   // fine once the first one is closed
    }

    @Test
    void aRejectedMessageDoesNotStartANewFile() throws Exception {
        try (Log log = new Log(dir, 30, 1000)) {
            log.append(bytes("hello"));
            byte[] tooBig = new byte[Record.MAX_MESSAGE_SIZE + 1];

            assertThrows(IllegalArgumentException.class, () -> log.append(tooBig));

            assertFalse(Files.exists(dir.resolve("00000000000000000001.log")));
        }
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }
}
