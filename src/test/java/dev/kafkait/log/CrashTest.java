package dev.kafkait.log;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.BufferedReader;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class CrashTest {

    @TempDir
    Path dir;

    @Test
    void keepsEveryAcknowledgedMessageAfterKill() throws Exception {
        long saved = 0;

        for (int round = 1; round <= 5; round++) {
            long lastAcknowledged = writeUntilKilled(saved, 100 * round);

            try (Log log = new Log(dir, CrashWriter.SEGMENT_SIZE, 100)) {
                saved = countMessages(log);
            }
            assertTrue(saved > lastAcknowledged,
                    "acknowledged up to " + lastAcknowledged + " but only " + saved + " were saved");
        }
    }

    /** Starts CrashWriter in its own process, kills it, and returns the last offset it printed. */
    private long writeUntilKilled(long firstOffset, int killAfter) throws Exception {
        Process writer = new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp", System.getProperty("java.class.path"),
                CrashWriter.class.getName(), dir.toString(), String.valueOf(firstOffset))
                .redirectError(ProcessBuilder.Redirect.INHERIT)
                .start();

        long last = -1;
        int count = 0;
        try (BufferedReader output = writer.inputReader()) {
            String line;
            while ((line = output.readLine()) != null) {
                last = Long.parseLong(line);
                if (++count == killAfter) writer.toHandle().destroyForcibly();   // kill -9 on Linux
            }
        } finally {
            writer.destroyForcibly().waitFor();
        }
        assertTrue(count >= killAfter, "the writer stopped by itself after " + count + " messages");
        return last;
    }

    /** Checks every message in the log and returns how many there are. */
    private static long countMessages(Log log) throws Exception {
        long offset = 0;
        while (true) {
            byte[] message;
            try {
                message = log.read(offset);
            } catch (IndexOutOfBoundsException endOfLog) {
                return offset;
            }
            assertArrayEquals(CrashWriter.message(offset), message);
            offset++;
        }
    }
}
