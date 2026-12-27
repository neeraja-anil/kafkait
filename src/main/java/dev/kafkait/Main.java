package dev.kafkait;

import dev.kafkait.log.Log;
import dev.kafkait.net.Client;
import dev.kafkait.net.Server;
import java.io.IOException;
import java.net.ConnectException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

/** The command line tool. */
public final class Main {

    private static final int PORT = 9095;
    private static final Path DATA_DIR = Path.of("data");
    private static final long SEGMENT_SIZE = 100 * 1024 * 1024;   // 100 MB
    private static final long SYNC_EVERY_MS = 100;

    public static void main(String[] args) {
        try {
            String command = args.length == 0 ? "" : args[0];
            if (command.equals("serve") && args.length == 1) {
                serve();
            } else if (command.equals("produce") && args.length == 2) {
                produce(args[1]);
            } else if (command.equals("fetch") && args.length == 2) {
                fetch(Long.parseLong(args[1]));
            } else {
                fail("Usage:\n  kafkait serve\n  kafkait produce <message>\n  kafkait fetch <offset>");
            }
        } catch (NumberFormatException e) {
            fail("The offset must be a number");
        } catch (ConnectException e) {
            fail("No server is running. Start one with: kafkait serve");
        } catch (IOException e) {
            fail(e.getMessage());
        }
    }

    private static void serve() throws IOException {
        Log log = new Log(DATA_DIR, SEGMENT_SIZE, SYNC_EVERY_MS);
        Server server;
        try {
            server = new Server(log, PORT);
        } catch (IOException e) {
            log.close();
            throw e;
        }

        // runs on Ctrl+C, but not on kill -9
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try (log; server) {
                System.out.println("Stopping");
            } catch (IOException e) {
                System.err.println("Could not stop cleanly: " + e);
            }
        }));
        System.out.println("Kafkait is listening on port " + server.port());
    }

    private static void produce(String message) throws IOException {
        try (Client client = new Client("localhost", PORT)) {
            System.out.println("offset " + client.produce(message.getBytes(StandardCharsets.UTF_8)));
        }
    }

    private static void fetch(long offset) throws IOException {
        try (Client client = new Client("localhost", PORT)) {
            System.out.println(new String(client.fetch(offset), StandardCharsets.UTF_8));
        }
    }

    private static void fail(String message) {
        System.err.println(message);
        System.exit(1);
    }
}
