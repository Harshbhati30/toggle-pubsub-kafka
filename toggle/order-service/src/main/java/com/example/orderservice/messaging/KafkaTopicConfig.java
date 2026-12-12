package com.example.orderservice.messaging;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Kafka only (profile "kafka"): declares the topic with a fixed number of partitions.
 * On startup Spring creates it if missing, or adds partitions if it exists with fewer.
 * (Kafka can only increase partitions, never reduce them.)
 */
@Configuration
@Profile("kafka")
public class KafkaTopicConfig {

    @Bean
    NewTopic orderEventsTopic(@Value("${kafka.topic}") String name,
                              @Value("${kafka.topic.partitions:3}") int partitions) {
        return TopicBuilder.name(name).partitions(partitions).replicas(1).build();
    }
}
