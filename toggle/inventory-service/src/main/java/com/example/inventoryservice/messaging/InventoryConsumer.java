package com.example.inventoryservice.messaging;

import com.example.inventoryservice.event.OrderPlacedEvent;
import com.example.inventoryservice.service.InventoryService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/** Kafka adapter (profile "kafka"): the CONSUMER in consumer group inventory-group. */
@Component
@Profile("kafka")
public class InventoryConsumer {

    private static final Logger log = LoggerFactory.getLogger(InventoryConsumer.class);

    private final JsonMapper jsonMapper;
    private final InventoryService inventoryService;

    public InventoryConsumer(JsonMapper jsonMapper, InventoryService inventoryService) {
        this.jsonMapper = jsonMapper;
        this.inventoryService = inventoryService;
    }

    /** Kafka calls this method for every message on the topic. */
    @KafkaListener(topics = "${kafka.topic}", groupId = "${kafka.consumer.group}")
    public void consume(String json) {
        log.info("Consumed: {}", json);
        inventoryService.updateStock(jsonMapper.readValue(json, OrderPlacedEvent.class));
    }
}
