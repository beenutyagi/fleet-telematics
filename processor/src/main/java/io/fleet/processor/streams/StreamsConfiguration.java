package io.fleet.processor.streams;

import io.fleet.common.Topics;
import io.fleet.processor.ProcessorProperties;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.kafka.config.StreamsBuilderFactoryBeanConfigurer;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

@Configuration
@EnableKafkaStreams
class StreamsConfiguration {

    private static final Logger log = LoggerFactory.getLogger(StreamsConfiguration.class);

    /** Includes the raw topic, because the processor may start before the ingestion API creates it. */
    @Bean
    KafkaAdmin.NewTopics processorTopics() {
        return new KafkaAdmin.NewTopics(
                vehicleTopic(Topics.RAW).build(),
                TopicBuilder.name(Topics.DEAD_LETTER).partitions(1).replicas(1).build(),
                outputTopic(Topics.CLEAN),
                outputTopic(Topics.VEHICLE_STATS),
                outputTopic(Topics.TRIPS),
                outputTopic(Topics.ALERTS));
    }

    private static TopicBuilder vehicleTopic(String name) {
        return TopicBuilder.name(name).partitions(Topics.VEHICLE_PARTITIONS).replicas(1);
    }

    private static NewTopic outputTopic(String name) {
        return vehicleTopic(name).config(TopicConfig.MESSAGE_TIMESTAMP_TYPE_CONFIG, "LogAppendTime").build();
    }

    @Autowired
    void buildTopology(StreamsBuilder builder, ProcessorProperties properties, MeterRegistry metrics) {
        FleetTopology.build(builder, properties, metrics);
    }

    /** Static, because the builder needs this bean before it can be passed to {@link #buildTopology}. */
    @Bean
    static StreamsBuilderFactoryBeanConfigurer replaceFailedThreads() {
        return factory -> factory.setStreamsUncaughtExceptionHandler(error -> {
            log.error("A stream thread failed and will be replaced", error);
            return StreamThreadExceptionResponse.REPLACE_THREAD;
        });
    }

    @Bean("streams")
    HealthIndicator streamsHealth(StreamsBuilderFactoryBean factory) {
        return () -> {
            KafkaStreams streams = factory.getKafkaStreams();
            KafkaStreams.State state = streams == null ? KafkaStreams.State.NOT_RUNNING : streams.state();
            // Rebalancing includes restoring state after a restart, when nothing is processed yet.
            return (state == KafkaStreams.State.RUNNING ? Health.up() : Health.down())
                    .withDetail("state", state.name()).build();
        };
    }
}
