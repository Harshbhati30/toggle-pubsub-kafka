package com.example.orderservice.messaging;

import com.example.orderservice.event.OrderPlacedEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/** Kafka adapter (profile "kafka"): the PRODUCER that sends ORDER_PLACED to the topic. */
@Component
@Profile("kafka")
public class OrderProducer implements OrderEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(OrderProducer.class);

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final JsonMapper jsonMapper;
    private final String topic;

    public OrderProducer(KafkaTemplate<String, String> kafkaTemplate, JsonMapper jsonMapper,
                         @Value("${kafka.topic}") String topic) {
        this.kafkaTemplate = kafkaTemplate;
        this.jsonMapper = jsonMapper;
        this.topic = topic;
    }

    @Override
    public void publish(OrderPlacedEvent event) {
        String json = jsonMapper.writeValueAsString(event);      // event -> JSON text
        kafkaTemplate.send(topic, event.orderId(), json);         // key = orderId, value = JSON
        log.info("Produced to topic '{}': {}", topic, json);
    }
}
