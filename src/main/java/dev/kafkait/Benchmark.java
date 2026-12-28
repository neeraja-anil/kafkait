package dev.kafkait;

import dev.kafkait.log.Log;
import dev.kafkait.net.Client;
import dev.kafkait.net.Server;
import dev.kafkait.topic.Broker;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

/** Measures how many messages per second Kafkait can save, and how long each one takes. */
final class Benchmark {

    private static final byte[] MESSAGE = new byte[100];
    private static final long SEGMENT_SIZE = 100 * 1024 * 1024;
    private static final long WARM_UP_MS = 1000;        // Java gets faster while it runs, so don't count the start
    private static final long MEASURE_MS = 2000;
    private static final int MAX_SAMPLES = 2_000_000;

    private Benchmark() {}

    private interface Send {
        void run() throws Exception;
    }

    private record Result(long count, double seconds, long[] sortedNanos) {
        double millis(double percentile) {
            return sortedNanos[(int) ((sortedNanos.length - 1) * percentile)] / 1e6;
        }
    }

    static void run() throws Exception {
        System.out.println("Saving messages of " + MESSAGE.length + " bytes. This takes about 25 seconds.\n");
        System.out.printf("%-34s %14s %12s %12s%n", "", "messages/sec", "median ms", "p99 ms");

        for (long syncEveryMs : new long[] {0, 10, 100, 1000}) {
            try (TempFolder folder = new TempFolder("bench-"); Log log = new Log(folder.path(), SEGMENT_SIZE, syncEveryMs)) {
                String sync = syncEveryMs == 0 ? "sync every write" : "sync every " + syncEveryMs + " ms";
                print("log only, " + sync, measure(List.of(() -> log.append(MESSAGE))));
            }
        }
        overTheNetwork(1, 100);
        overTheNetwork(50, 100);
        overTheNetwork(50, 0);
    }

    private static void overTheNetwork(int clientCount, long syncEveryMs) throws Exception {
        List<Client> clients = new ArrayList<>();
        try (TempFolder folder = new TempFolder("bench-");
             Broker broker = new Broker(folder.path(), SEGMENT_SIZE, syncEveryMs);
             Server server = new Server(broker, 0)) {
            broker.createTopic("bench", 3);
            List<Send> sends = new ArrayList<>();
            for (int i = 0; i < clientCount; i++) {
                Client client = new Client("localhost", server.port());
                clients.add(client);
                sends.add(() -> client.produce("bench", null, MESSAGE));
            }
            String sync = syncEveryMs == 0 ? "every write" : syncEveryMs + " ms";
            print("network, " + clientCount + " client" + (clientCount == 1 ? "" : "s") + ", " + sync, measure(sends));
            for (Client client : clients) client.close();
        }
    }

    /** Runs every sender on its own thread, again and again until the time is up. */
    private static Result measure(List<Send> senders) throws Exception {
        long start = System.nanoTime() + WARM_UP_MS * 1_000_000;
        long end = start + MEASURE_MS * 1_000_000;
        int samplesEach = MAX_SAMPLES / senders.size();

        List<Callable<long[]>> tasks = new ArrayList<>();
        for (Send sender : senders) {
            tasks.add(() -> {
                long[] nanos = new long[samplesEach];
                int count = 0;
                long before = System.nanoTime();
                while (before < end && count < samplesEach) {
                    sender.run();
                    long after = System.nanoTime();
                    if (before >= start) nanos[count++] = after - before;
                    before = after;
                }
                return Arrays.copyOf(nanos, count);
            });
        }

        try (ExecutorService threads = Executors.newFixedThreadPool(senders.size())) {
            List<long[]> all = new ArrayList<>();
            for (Future<long[]> result : threads.invokeAll(tasks)) all.add(result.get());
            double seconds = (System.nanoTime() - start) / 1e9;

            long[] merged = all.stream().flatMapToLong(Arrays::stream).sorted().toArray();
            return new Result(merged.length, seconds, merged);
        }
    }

    private static void print(String name, Result result) {
        System.out.printf("%-34s %,14.0f %12.3f %12.3f%n",
                name, result.count() / result.seconds(), result.millis(0.5), result.millis(0.99));
    }
}
