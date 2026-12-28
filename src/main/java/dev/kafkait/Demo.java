package dev.kafkait;

import dev.kafkait.net.Client;
import dev.kafkait.topic.Topic.Location;
import java.io.BufferedReader;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;

/** Kills real servers and consumers, and shows that nothing is lost. Uses its own port and folder. */
final class Demo implements AutoCloseable {

    private final TempFolder folder = new TempFolder("demo-");
    private final int port = freePort();
    private final List<Process> processes = new ArrayList<>();
    private Process server;

    private Demo() throws IOException {}

    static void run() throws Exception {
        try (Demo demo = new Demo()) {
            demo.startServer();
            demo.killTheServer();
            demo.killAConsumer();
        }
    }

    private void killTheServer() throws Exception {
        System.out.println("PART 1: kill the server with kill -9 while it is saving messages\n");
        try (Client client = connect()) {
            client.createTopic("payments", 3);
        }

        Map<Location, String> confirmed = new LinkedHashMap<>();
        for (int round = 1; round <= 3; round++) {
            Process victim = server;
            Thread killer = Thread.ofVirtual().start(() -> {
                try {
                    Thread.sleep(ThreadLocalRandom.current().nextInt(300, 900));
                } catch (InterruptedException e) {
                    return;
                }
                victim.destroyForcibly();       // kill -9 on Linux and macOS
            });

            try (Client client = connect()) {
                while (true) {
                    String message = "message-" + confirmed.size();
                    confirmed.put(client.produce("payments", null, bytes(message)), message);
                }
            } catch (IOException serverDied) {
                killer.join();
                victim.waitFor();
                System.out.printf("  round %d: killed the server after %,d confirmed messages%n", round, confirmed.size());
            }
            startServer();
        }

        int lost = 0;
        try (Client client = connect()) {
            for (Map.Entry<Location, String> entry : confirmed.entrySet()) {
                Location at = entry.getKey();
                try {
                    String found = new String(client.fetch("payments", at.partition(), at.offset()), StandardCharsets.UTF_8);
                    if (!found.equals(entry.getValue())) lost++;
                } catch (IOException missing) {
                    lost++;
                }
            }
        }
        System.out.printf("%n  Confirmed: %,d   Lost: %,d%n%n", confirmed.size(), lost);
        if (lost > 0) throw new IOException("The demo found lost messages");
    }

    private void killAConsumer() throws Exception {
        System.out.println("PART 2: kill one of three consumers that share the work\n");
        Set<String> seen = ConcurrentHashMap.newKeySet();
        try (Client client = connect()) {
            client.createTopic("orders", 3);
            List<Process> consumers = new ArrayList<>();
            for (int i = 1; i <= 3; i++) consumers.add(startConsumer(i, seen));
            Thread.sleep(3000);         // time to share the partitions

            for (int i = 1; i <= 6; i++) client.produce("orders", null, bytes("order-" + i));
            waitFor(seen, 6);

            System.out.println("\n  killing consumer 2, then sending 6 more orders\n");
            consumers.get(1).destroyForcibly().waitFor();
            for (int i = 7; i <= 12; i++) client.produce("orders", null, bytes("order-" + i));
            waitFor(seen, 12);
        }
        System.out.printf("%n  Sent: 12   Processed: %d%n", seen.size());
        if (seen.size() != 12) throw new IOException("The demo found orders that nobody processed");
    }

    private static void waitFor(Set<String> seen, int count) throws InterruptedException {
        for (int i = 0; i < 200 && seen.size() < count; i++) Thread.sleep(50);
    }

    private void startServer() throws Exception {
        server = start("serve").redirectOutput(ProcessBuilder.Redirect.DISCARD).start();
        processes.add(server);
        for (int i = 0; i < 100; i++) {
            try (Client client = connect()) {
                return;
            } catch (IOException notReadyYet) {
                if (!server.isAlive()) break;
                Thread.sleep(50);
            }
        }
        throw new IOException("The server did not start");
    }

    private Process startConsumer(int number, Set<String> seen) throws IOException {
        Process consumer = start("consume", "orders", "demo").start();
        processes.add(consumer);
        Thread.ofVirtual().start(() -> {
            try (BufferedReader output = consumer.inputReader()) {
                String line;
                while ((line = output.readLine()) != null) {
                    if (line.startsWith("Reading")) continue;
                    System.out.println("  consumer " + number + " | " + line);
                    if (line.contains(": order-")) seen.add(line.substring(line.indexOf(": order-") + 2));
                }
            } catch (IOException stopped) {
                // the consumer was killed
            }
        });
        return consumer;
    }

    /** Runs the command line tool in its own process, so that killing it is a real crash. */
    private ProcessBuilder start(String... arguments) {
        List<String> command = new ArrayList<>(List.of(
                ProcessHandle.current().info().command().orElse("java"),
                "-cp", System.getProperty("java.class.path"), Main.class.getName()));
        command.addAll(List.of(arguments));

        ProcessBuilder builder = new ProcessBuilder(command).redirectError(ProcessBuilder.Redirect.INHERIT);
        builder.environment().put("KAFKAIT_PORT", String.valueOf(port));
        builder.environment().put("KAFKAIT_DASHBOARD_PORT", "0");       // any free port
        builder.environment().put("KAFKAIT_DATA", folder.path().toString());
        return builder;
    }

    private Client connect() throws IOException {
        return new Client("localhost", port);
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    @Override
    public void close() throws Exception {
        for (Process process : processes) process.destroyForcibly().waitFor();
        folder.close();
    }
}
