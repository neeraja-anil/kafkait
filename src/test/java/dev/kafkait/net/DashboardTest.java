package dev.kafkait.net;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.kafkait.topic.Broker;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DashboardTest {

    @TempDir
    Path dir;

    private Broker broker;
    private Dashboard dashboard;

    @BeforeEach
    void start() throws IOException {
        broker = new Broker(dir, 10_000, 1000);
        dashboard = new Dashboard(broker, 0);
    }

    @AfterEach
    void stop() throws IOException {
        dashboard.close();
        broker.close();
    }

    @Test
    void showsAnEmptyServer() throws Exception {
        assertEquals("{\"consumers\":0,\"partitions\":[],\"groups\":[]}", get("/status").body());
    }

    @Test
    void showsHowFarAGroupIsBehind() throws Exception {
        broker.createTopic("payments", 1);
        for (int i = 0; i < 5; i++) broker.topic("payments").append(null, new byte[] {1});
        broker.commit("ledger", "payments", 0, 2);

        assertEquals("{\"consumers\":0,"
                + "\"partitions\":[{\"topic\":\"payments\",\"partition\":0,\"messages\":5}],"
                + "\"groups\":[{\"group\":\"ledger\",\"topic\":\"payments\",\"partition\":0,"
                + "\"next\":2,\"end\":5,\"owner\":null}]}", get("/status").body());
    }

    @Test
    void showsAGroupBeforeItsFirstCommit() throws Exception {
        broker.createTopic("payments", 1);
        String member = broker.joinGroup("ledger", "payments");
        broker.heartbeat("ledger", "payments", member, List.of());

        String status = get("/status").body();
        assertTrue(status.contains("\"consumers\":1"), status);
        assertTrue(status.contains("\"owner\":\"" + member.substring(0, 8) + "\""), status);
    }

    @Test
    void servesThePageAndNothingElse() throws Exception {
        assertTrue(get("/").body().contains("<title>Kafkait</title>"));
        assertEquals(404, get("/data/payments.topic").statusCode());
    }

    private HttpResponse<String> get(String path) throws Exception {
        URI uri = URI.create("http://localhost:" + dashboard.port() + path);
        return HttpClient.newHttpClient().send(HttpRequest.newBuilder(uri).build(), HttpResponse.BodyHandlers.ofString());
    }
}
