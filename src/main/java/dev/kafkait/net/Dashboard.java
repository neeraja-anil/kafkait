package dev.kafkait.net;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import dev.kafkait.topic.Broker;
import dev.kafkait.topic.Broker.GroupStatus;
import dev.kafkait.topic.Broker.PartitionStatus;
import dev.kafkait.topic.Broker.Status;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;

/** A web page that shows partitions, offsets and lag. It can only look, never change anything. */
public final class Dashboard implements AutoCloseable {

    private final Broker broker;
    private final HttpServer http;
    private final ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor();
    private final byte[] page;

    /** Port 0 picks a free one. */
    public Dashboard(Broker broker, int port) throws IOException {
        this.broker = broker;
        try (InputStream in = Dashboard.class.getResourceAsStream("/dashboard.html")) {
            if (in == null) throw new IOException("dashboard.html is missing, run: mvn compile");
            page = in.readAllBytes();
        }
        http = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), port), 0);
        http.setExecutor(threads);
        http.createContext("/", this::answer);
        http.start();
    }

    public int port() {
        return http.getAddress().getPort();
    }

    private void answer(HttpExchange exchange) throws IOException {
        try (exchange) {
            switch (exchange.getRequestURI().getPath()) {
                case "/" -> send(exchange, 200, "text/html; charset=utf-8", page);
                case "/status" -> send(exchange, 200, "application/json",
                        json(broker.status()).getBytes(StandardCharsets.UTF_8));
                default -> send(exchange, 404, "text/plain", "Not found".getBytes(StandardCharsets.UTF_8));
            }
        }
    }

    private static void send(HttpExchange exchange, int code, String type, byte[] body) throws IOException {
        exchange.getResponseHeaders().set("Content-Type", type);
        exchange.getResponseHeaders().set("Cache-Control", "no-store");
        exchange.sendResponseHeaders(code, body.length);
        exchange.getResponseBody().write(body);
    }

    // Topic and group names can't contain quotes, so they need no escaping

    private static String json(Status status) {
        return "{\"consumers\":" + status.consumers()
                + ",\"partitions\":" + status.partitions().stream().map(Dashboard::json).collect(Collectors.joining(",", "[", "]"))
                + ",\"groups\":" + status.groups().stream().map(Dashboard::json).collect(Collectors.joining(",", "[", "]"))
                + "}";
    }

    private static String json(PartitionStatus p) {
        return "{\"topic\":\"%s\",\"partition\":%d,\"messages\":%d}".formatted(p.topic(), p.partition(), p.messages());
    }

    private static String json(GroupStatus g) {
        String owner = g.owner() == null ? "null" : "\"" + g.owner() + "\"";
        return "{\"group\":\"%s\",\"topic\":\"%s\",\"partition\":%d,\"next\":%d,\"end\":%d,\"owner\":%s}"
                .formatted(g.group(), g.topic(), g.partition(), g.next(), g.end(), owner);
    }

    @Override
    public void close() {
        http.stop(0);
        threads.shutdown();
    }
}
