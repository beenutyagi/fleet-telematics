package io.fleet.simulator;

import static org.assertj.core.api.Assertions.assertThat;

import com.sun.net.httpserver.HttpServer;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;

class IngestionClientTest {

    @Test
    void retriesTheSameBatchUntilItIsAccepted() throws Exception {
        List<Integer> answers = List.of(503, 429, 202);
        List<String> bodies = new CopyOnWriteArrayList<>();
        var server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/api/v1/events", exchange -> {
            bodies.add(exchange.getRequestHeaders().getFirst("X-API-Key")
                    + new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            exchange.sendResponseHeaders(answers.get(bodies.size() - 1), -1);
            exchange.close();
        });
        server.start();
        try {
            new IngestionClient("http://127.0.0.1:" + server.getAddress().getPort(), "key", Duration.ofMillis(1))
                    .send(List.of("{}", "{}"));
        } finally {
            server.stop(0);
        }
        assertThat(bodies).containsExactly("key[{},{}]", "key[{},{}]", "key[{},{}]");
    }
}
