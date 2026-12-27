package io.fleet.simulator;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.web.client.RestClient;

@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT, properties = "simulator.enabled=false")
class SimulatorApplicationTest {

    @LocalServerPort
    int port;

    @Test
    void reportsReady() {
        assertThat(get("/actuator/health/readiness")).contains("\"status\":\"UP\"");
    }

    private String get(String path) {
        return RestClient.create("http://localhost:" + port).get().uri(path).retrieve().body(String.class);
    }
}
