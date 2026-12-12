package com.example.notificationservice.messaging;

import com.example.notificationservice.event.OrderPlacedEvent;
import com.example.notificationservice.service.NotificationService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/** Kafka adapter (profile "kafka"): the CONSUMER in consumer group notification-group. */
@Component
@Profile("kafka")
public class NotificationConsumer {

    private static final Logger log = LoggerFactory.getLogger(NotificationConsumer.class);

    private final JsonMapper jsonMapper;
    private final NotificationService notificationService;

    public NotificationConsumer(JsonMapper jsonMapper, NotificationService notificationService) {
        this.jsonMapper = jsonMapper;
        this.notificationService = notificationService;
    }

    /** Kafka calls this method for every message on the topic. */
    @KafkaListener(topics = "${kafka.topic}", groupId = "${kafka.consumer.group}")
    public void consume(String json) {
        log.info("Consumed: {}", json);
        notificationService.sendConfirmation(jsonMapper.readValue(json, OrderPlacedEvent.class));
    }
}
