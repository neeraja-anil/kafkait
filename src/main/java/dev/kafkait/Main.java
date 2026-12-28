package dev.kafkait;

import dev.kafkait.net.Client;
import dev.kafkait.net.Consumer;
import dev.kafkait.net.Consumer.Message;
import dev.kafkait.net.Dashboard;
import dev.kafkait.net.Server;
import dev.kafkait.topic.Broker;
import dev.kafkait.topic.Topic.Location;
import java.io.EOFException;
import java.io.IOException;
import java.net.ConnectException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/** The command line tool. */
public final class Main {

    private static final int PORT = Integer.parseInt(setting("KAFKAIT_PORT", "9095"));
    private static final int DASHBOARD_PORT = Integer.parseInt(setting("KAFKAIT_DASHBOARD_PORT", "9096"));
    private static final Path DATA_DIR = Path.of(setting("KAFKAIT_DATA", "data"));
    private static final long SEGMENT_SIZE = 100 * 1024 * 1024;   // 100 MB
    private static final long SYNC_EVERY_MS = 100;

    private static final String USAGE = """
            Usage:
              kafkait serve
              kafkait create <topic> <partitions>
              kafkait topics
              kafkait produce <topic> [key] <message>
              kafkait fetch <topic> <partition> <offset>
              kafkait read <topic> <partition> <offset>
              kafkait readAll <topic>
              kafkait consume <topic> <group>
              kafkait demo
              kafkait bench""";

    public static void main(String[] args) {
        try {
            String command = args.length == 0 ? "" : args[0];
            if (command.equals("serve") && args.length == 1) {
                serve();
            } else if (command.equals("create") && args.length == 3) {
                create(args[1], Integer.parseInt(args[2]));
            } else if (command.equals("topics") && args.length == 1) {
                topics();
            } else if (command.equals("produce") && args.length == 3) {
                produce(args[1], null, args[2]);
            } else if (command.equals("produce") && args.length == 4) {
                produce(args[1], args[2], args[3]);
            } else if (command.equals("fetch") && args.length == 4) {
                fetch(args[1], Integer.parseInt(args[2]), Long.parseLong(args[3]));
            } else if (command.equals("read") && args.length == 4) {
                read(args[1], Integer.parseInt(args[2]), Long.parseLong(args[3]));
            } else if (command.equals("readAll") && args.length == 2) {
                readAll(args[1]);
            } else if (command.equals("consume") && args.length == 3) {
                consume(args[1], args[2]);
            } else if (command.equals("demo") && args.length == 1) {
                Demo.run();
            } else if (command.equals("bench") && args.length == 1) {
                Benchmark.run();
            } else {
                fail(USAGE);
            }
        } catch (NumberFormatException e) {
            fail("Partitions and offsets must be numbers");
        } catch (ConnectException e) {
            fail("No server is running. Start one with: kafkait serve");
        } catch (EOFException e) {
            fail("The server closed the connection");
        } catch (InterruptedException e) {
            fail("Interrupted");
        } catch (Exception e) {
            fail(e.getMessage() == null ? e.toString() : e.getMessage());
        }
    }

    private static void serve() throws IOException {
        Broker broker = new Broker(DATA_DIR, SEGMENT_SIZE, SYNC_EVERY_MS);
        Server server;
        try {
            server = new Server(broker, PORT);
        } catch (IOException e) {
            broker.close();
            throw e;
        }

        Dashboard dashboard = startDashboard(broker);

        // runs on Ctrl+C, but not on kill -9
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try (broker; server; dashboard) {
                System.out.println("Stopping");
            } catch (IOException e) {
                System.err.println("Could not stop cleanly: " + e);
            }
        }));
        System.out.println("Kafkait is listening on port " + server.port());
        if (dashboard != null) System.out.println("Dashboard: http://localhost:" + dashboard.port());
    }

    /** The server is useful without a dashboard, so a problem here must not stop it. */
    private static Dashboard startDashboard(Broker broker) {
        try {
            return new Dashboard(broker, DASHBOARD_PORT);
        } catch (IOException e) {
            System.err.println("No dashboard, port " + DASHBOARD_PORT + ": " + e.getMessage());
            return null;
        }
    }

    private static void create(String topic, int partitions) throws IOException {
        try (Client client = new Client("localhost", PORT)) {
            client.createTopic(topic, partitions);
            System.out.println("created " + topic);
        }
    }

    private static void topics() throws IOException {
        try (Client client = new Client("localhost", PORT)) {
            client.topics().forEach((topic, partitions) -> System.out.println(topic + ", partitions: " + partitions));
        }
    }

    private static void produce(String topic, String key, String message) throws IOException {
        try (Client client = new Client("localhost", PORT)) {
            Location saved = client.produce(topic, key == null ? null : bytes(key), bytes(message));
            System.out.println("partition " + saved.partition() + ", offset " + saved.offset());
        }
    }

    private static void fetch(String topic, int partition, long offset) throws IOException {
        try (Client client = new Client("localhost", PORT)) {
            System.out.println(new String(client.fetch(topic, partition, offset), StandardCharsets.UTF_8));
        }
    }

    private static void read(String topic, int partition, long from) throws IOException {
        try (Client client = new Client("localhost", PORT)) {
            long end = client.progress("read", topic, partition).end();
            for (long offset = from; offset < end; offset++) {
                byte[] message = client.fetch(topic, partition, offset);
                System.out.println("partition " + partition + ", offset " + offset + ": "
                        + new String(message, StandardCharsets.UTF_8));
            }
        }
    }

    private static void readAll(String topic) throws IOException {
        Integer count;
        try (Client client = new Client("localhost", PORT)) {
            count = client.topics().get(topic);
        }
        if (count == null) throw new IOException("No topic named " + topic);
        for (int partition = 0; partition < count; partition++) {
            read(topic, partition, 0);
        }
    }

    /** Prints new messages until you stop it. */
    private static void consume(String topic, String group) throws IOException, InterruptedException {
        // Ctrl+C asks the loop to stop, then waits a moment so it can leave the group properly
        CountDownLatch stopRequested = new CountDownLatch(1);
        CountDownLatch stopped = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            stopRequested.countDown();
            try {
                stopped.await(2, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                // the program is ending anyway
            }
        }));

        try (Consumer consumer = new Consumer("localhost", PORT, topic, group)) {
            System.out.println("Reading " + topic + " as " + group + ", press Ctrl+C to stop");
            List<Integer> partitions = null;
            while (stopRequested.getCount() > 0) {
                Message message = consumer.poll();
                if (!consumer.partitions().equals(partitions)) {
                    partitions = consumer.partitions();
                    System.out.println("My partitions: " + partitions);
                }
                if (message == null) {
                    stopRequested.await(200, TimeUnit.MILLISECONDS);     // nothing new, so wait a little
                    continue;
                }

                // process first, then commit: a crash in between repeats a message, but never loses one
                System.out.println("partition " + message.partition() + ", offset " + message.offset() + ": "
                        + new String(message.value(), StandardCharsets.UTF_8));
                if (!consumer.commit(message)) {
                    System.out.println("Not saved: partition " + message.partition() + " now has another owner");
                }
            }
            System.out.println("Leaving the group");
        } finally {
            stopped.countDown();
        }
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    /** Reads an environment variable. */
    private static String setting(String name, String defaultValue) {
        return System.getenv().getOrDefault(name, defaultValue);
    }

    private static void fail(String message) {
        System.err.println(message);
        System.exit(1);
    }
}
