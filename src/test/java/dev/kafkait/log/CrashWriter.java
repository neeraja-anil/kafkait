package dev.kafkait.log;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

/** Appends messages forever and prints each offset it gets back. CrashTest runs this and kills it. */
class CrashWriter {

    static final long SEGMENT_SIZE = 5_000_000;

    public static void main(String[] args) throws Exception {
        long next = Long.parseLong(args[1]);

        try (Log log = new Log(Path.of(args[0]), SEGMENT_SIZE, 100)) {
            while (true) {
                long offset = log.append(message(next));
                System.out.println(offset);      // this is the acknowledgement
                next++;
            }
        }
    }

    /** Different for every offset, and big, so a kill is more likely to land in the middle of a write. */
    static byte[] message(long offset) {
        return ("message-" + offset + "-").repeat(5_000).getBytes(StandardCharsets.UTF_8);
    }
}
