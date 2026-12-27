package io.fleet.query;

import java.util.Map;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

/** Lets the dashboard check that it can reach this API. */
@RestController
class StatusController {

    @GetMapping("/api/v1/status")
    Map<String, String> status() {
        return Map.of("status", "ok");
    }
}
