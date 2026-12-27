package io.fleet.ingestion;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.fleet.common.DeadLetter;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import tools.jackson.databind.json.JsonMapper;

class ProtectionTest {

    @Test
    void limitsEachClientSeparately() throws Exception {
        var filter = new RateLimitFilter(new IngestionProperties.RateLimit(1, 2));
        assertThat(status(filter, "10.0.0.1")).isEqualTo(200);
        assertThat(status(filter, "10.0.0.1")).isEqualTo(200);
        assertThat(status(filter, "10.0.0.1")).isEqualTo(429);
        assertThat(status(filter, "10.0.0.2")).isEqualTo(200);
    }

    private static int status(RateLimitFilter filter, String address) throws Exception {
        var request = new MockHttpServletRequest();
        request.setRemoteAddr(address);
        var response = new MockHttpServletResponse();
        filter.doFilter(request, response, new MockFilterChain());
        return response.getStatus();
    }

    @Test
    void reportsUnavailableWhenKafkaDoesNotConfirm() {
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        when(kafka.send(anyString(), anyString()))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("down")));
        var letter = new DeadLetter("test", Instant.EPOCH, List.of("bad"), "x");
        assertThatThrownBy(() -> new EventPublisher(kafka, new JsonMapper()).publish(List.of(), List.of(letter)))
                .isInstanceOf(EventPublisher.UnavailableException.class);
    }

    @Test
    void refusesToStartWithAWeakApiKey() {
        assertThatThrownBy(() -> new IngestionProperties("short", null, 1, 1, null, null, null))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
