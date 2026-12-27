package io.fleet.ingestion;

import io.fleet.common.Topics;
import jakarta.servlet.Filter;
import java.time.Clock;
import java.util.List;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.web.cors.CorsConfiguration;
import org.springframework.web.cors.UrlBasedCorsConfigurationSource;
import org.springframework.web.filter.CorsFilter;

@Configuration
class IngestionConfig {

    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }

    @Bean
    NewTopic rawTopic() {
        return TopicBuilder.name(Topics.RAW).partitions(Topics.VEHICLE_PARTITIONS).replicas(1).build();
    }

    @Bean
    NewTopic deadLetterTopic() {
        return TopicBuilder.name(Topics.DEAD_LETTER).partitions(1).replicas(1).build();
    }

    // Filter order: CORS, then rate limit, then API key.

    /** Browsers on other origins are refused unless the origin is listed. None is by default. */
    @Bean
    FilterRegistrationBean<Filter> corsFilter(IngestionProperties properties) {
        var cors = new CorsConfiguration();
        cors.setAllowedOrigins(properties.allowedOrigins());
        cors.setAllowedMethods(List.of("POST"));
        cors.setAllowedHeaders(List.of("Content-Type", ApiKeyFilter.HEADER));
        var source = new UrlBasedCorsConfigurationSource();
        source.registerCorsConfiguration("/**", cors);
        return apiFilter(new CorsFilter(source), 1);
    }

    @Bean
    FilterRegistrationBean<Filter> rateLimitFilter(IngestionProperties properties) {
        return apiFilter(new RateLimitFilter(properties.rateLimit()), 2);
    }

    @Bean
    FilterRegistrationBean<Filter> apiKeyFilter(IngestionProperties properties) {
        return apiFilter(new ApiKeyFilter(properties.apiKey()), 3);
    }

    private static FilterRegistrationBean<Filter> apiFilter(Filter filter, int order) {
        var registration = new FilterRegistrationBean<>(filter);
        registration.addUrlPatterns("/api/*");
        registration.setOrder(order);
        return registration;
    }
}
