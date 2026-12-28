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
import java.util.Arrays;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class SegmentTest {

    @TempDir
    Path dir;

    @Test
    void appendReturnsIncreasingOffsets() throws Exception {
        Path file = dir.resolve("test.log");

        try (Segment segment = new Segment(file,0, false)) {
            assertEquals(0, segment.append(bytes("hello")));
            assertEquals(1, segment.append(bytes("hi")));
            assertEquals(2, segment.append(bytes("bye")));
        }

        assertEquals(34, Files.size(file));   // 13 + 10 + 11
    }

    @Test
    void readsMessagesBackByOffset() throws Exception {
        try (Segment segment = new Segment(dir.resolve("test.log"), 0, false)) {
            segment.append(bytes("hello"));
            segment.append(bytes("hi"));
            segment.append(bytes("bye"));

            assertArrayEquals(bytes("hi"), segment.read(1));
            assertArrayEquals(bytes("bye"), segment.read(2));
            assertArrayEquals(bytes("hello"), segment.read(0));
            assertThrows(IndexOutOfBoundsException.class, () -> segment.read(3));
            assertThrows(IndexOutOfBoundsException.class, () -> segment.read(-1));
        }
    }

    @Test
    void keepsMessagesAfterReopening() throws Exception {
        Path file = dir.resolve("test.log");

        try (Segment segment = new Segment(file, 0, false)) {
            segment.append(bytes("hello"));
            segment.append(bytes("hi"));
        }

        try (Segment segment = new Segment(file, 0, false)) {
            assertArrayEquals(bytes("hello"), segment.read(0));
            assertEquals(2, segment.append(bytes("bye")));
            assertArrayEquals(bytes("hi"), segment.read(1));
            assertArrayEquals(bytes("bye"), segment.read(2));
        }
    }

    @Test
    void keepsTenThousandMessagesAfterReopening() throws Exception {
        Path file = dir.resolve("test.log");
        int count = 10_000;

        try (Segment segment = new Segment(file, 0, false)) {
            for (int i = 0; i < count; i++) {
                segment.append(bytes("message-" + i));
            }
        }

        try (Segment segment = new Segment(file, 0, false)) {
            for (int i = 0; i < count; i++) {
                assertArrayEquals(bytes("message-" + i), segment.read(i));
            }
        }
    }

    @Test
    void acceptsTheLargestMessageButNothingBigger() throws Exception {
        byte[] largest = new byte[Record.MAX_MESSAGE_SIZE];
        largest[largest.length - 1] = 1;   // so we notice if the end goes missing

        try (Segment segment = new Segment(dir.resolve("test.log"), 0, false)) {
            segment.append(largest);

            assertArrayEquals(largest, segment.read(0));
            assertThrows(IllegalArgumentException.class,
                    () -> segment.append(new byte[Record.MAX_MESSAGE_SIZE + 1]));

            // the rejected message must not use up an offset
            assertEquals(1, segment.append(bytes("next")));
        }
    }

    @Test
    void detectsAMessageDamagedOnDisk() throws Exception {
        Path file = dir.resolve("test.log");
        try (Segment segment = new Segment(file, 0, false)) {
            segment.append(bytes("hello"));
            segment.append(bytes("hi"));
        }

        try (FileChannel channel = FileChannel.open(file, StandardOpenOption.WRITE)) {
            channel.write(ByteBuffer.wrap(bytes("x")), Record.HEADER_SIZE);   // "hello" becomes "xello"
        }

        try (Segment segment = new Segment(file, 0, false)) {
            IllegalArgumentException error =
                    assertThrows(IllegalArgumentException.class, () -> segment.read(0));
            assertEquals("Checksum mismatch", error.getMessage());

            // the other message is still fine
            assertArrayEquals(bytes("hi"), segment.read(1));
        }
    }

    @Test
    void cutsOffAHalfWrittenLastRecord() throws Exception {
        Path file = dir.resolve("test.log");
        try (Segment segment = new Segment(file, 0, false)) {
            segment.append(bytes("hello"));   // bytes 0 to 12
            segment.append(bytes("bye"));     // bytes 13 to 23
        }

        // pretend a crash lost the last 2 bytes
        try (FileChannel channel = FileChannel.open(file, StandardOpenOption.WRITE)) {
            channel.truncate(22);
        }

        try (Segment segment = new Segment(file, 0, false)) {
            assertEquals(13, Files.size(file));   // the broken record is gone
            assertArrayEquals(bytes("hello"), segment.read(0));
            assertEquals(1, segment.append(bytes("new")));
            assertArrayEquals(bytes("new"), segment.read(1));
        }
    }

    @Test
    void keepsACopyOfWhatItCutsOff() throws Exception {
        Path file = dir.resolve("test.log");
        try (Segment segment = new Segment(file, 0, false)) {
            for (int i = 0; i < 10; i++) segment.append(bytes("message-" + i));   // 17 bytes each
        }
        Files.delete(dir.resolve("test.index"));      // so that it scans the file

        // damage the length of message 3
        try (FileChannel channel = FileChannel.open(file, StandardOpenOption.WRITE)) {
            channel.write(ByteBuffer.allocate(4).putInt(0, 500_000), 51);
        }
        byte[] lost = Arrays.copyOfRange(Files.readAllBytes(file), 51, 170);

        new Segment(file, 0, false).close();

        assertEquals(51, Files.size(file));
        assertArrayEquals(lost, Files.readAllBytes(dir.resolve("test.log.cut")));
    }

    @Test
    void countsOffsetsFromTheBaseOffset() throws Exception {
        try (Segment segment = new Segment(dir.resolve("test.log"), 1000, false)) {
            assertEquals(1000, segment.append(bytes("hello")));
            assertEquals(1001, segment.append(bytes("hi")));

            assertArrayEquals(bytes("hi"), segment.read(1001));
            assertThrows(IndexOutOfBoundsException.class, () -> segment.read(999));
            assertThrows(IndexOutOfBoundsException.class, () -> segment.read(1002));
        }
    }

    @Test
    void readsMessagesBetweenIndexEntries() throws Exception {
        try (Segment segment = new Segment(dir.resolve("test.log"), 1000, false)) {
            for (int i = 0; i < 250; i++) {
                assertEquals(1000 + i, segment.append(bytes("message-" + i)));
            }

            for (int i : new int[] {0, 99, 100, 101, 199, 200, 249}) {
                assertArrayEquals(bytes("message-" + i), segment.read(1000 + i));
            }
            assertThrows(IndexOutOfBoundsException.class, () -> segment.read(1250));
        }
    }

    @Test
    void rebuildsAMissingOrDamagedIndex() throws Exception {
        Path file = dir.resolve("test.log");
        Path index = dir.resolve("test.index");
        appendMessages(file, 0, 250);

        Files.delete(index);
        assertMessagesReadable(file, 250);

        byte[] damaged = Files.readAllBytes(index);
        damaged[0]++;
        Files.write(index, damaged);
        assertMessagesReadable(file, 250);

        Files.write(index, new byte[3]);
        assertMessagesReadable(file, 250);
    }

    @Test
    void ignoresAnOutdatedIndex() throws Exception {
        Path file = dir.resolve("test.log");
        Path index = dir.resolve("test.index");
        appendMessages(file, 0, 150);
        byte[] oldIndex = Files.readAllBytes(index);
        appendMessages(file, 150, 250);

        // pretend the broker was killed before it could save the new index
        Files.write(index, oldIndex);

        assertMessagesReadable(file, 250);
    }

    @Test
    void usesTheSavedIndexInsteadOfScanning() throws Exception {
        Path file = dir.resolve("test.log");
        appendMessages(file, 0, 250);

        // break the first record's length: a scan would fail on it
        try (FileChannel channel = FileChannel.open(file, StandardOpenOption.WRITE)) {
            channel.write(ByteBuffer.allocate(4).putInt(0, -1), 0);
        }

        try (Segment segment = new Segment(file, 0, false)) {
            assertArrayEquals(bytes("message-249"), segment.read(249));
        }
    }

    private static void appendMessages(Path file, int from, int to) throws Exception {
        try (Segment segment = new Segment(file, 0, false)) {
            for (int i = from; i < to; i++) {
                assertEquals(i, segment.append(bytes("message-" + i)));
            }
        }
    }

    private static void assertMessagesReadable(Path file, int count) throws Exception {
        try (Segment segment = new Segment(file, 0, false)) {
            assertEquals(count, segment.nextOffset());
            for (int i = 0; i < count; i++) {
                assertArrayEquals(bytes("message-" + i), segment.read(i));
            }
        }
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }
}
