package com.example.inventoryservice.messaging;

import com.example.inventoryservice.event.OrderPlacedEvent;
import com.example.inventoryservice.service.InventoryService;
import com.google.cloud.spring.pubsub.core.PubSubTemplate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.annotation.Profile;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/** Pub/Sub adapter (profile "pubsub"): the SUBSCRIBER listening on inventory-sub. */
@Component
@Profile("pubsub")
public class InventorySubscriber {

    private static final Logger log = LoggerFactory.getLogger(InventorySubscriber.class);

    private final PubSubTemplate pubSubTemplate;
    private final JsonMapper jsonMapper;
    private final InventoryService inventoryService;
    private final String subscription;

    public InventorySubscriber(PubSubTemplate pubSubTemplate, JsonMapper jsonMapper,
                             InventoryService inventoryService,
                             @Value("${gcp.pubsub.subscription}") String subscription) {
        this.pubSubTemplate = pubSubTemplate;
        this.jsonMapper = jsonMapper;
        this.inventoryService = inventoryService;
        this.subscription = subscription;
    }

    /** Starts listening once the application has fully started. */
    @EventListener(ApplicationReadyEvent.class)
    public void startListening() {
        pubSubTemplate.subscribe(subscription, message -> {
            String json = message.getPubsubMessage().getData().toStringUtf8();
            log.info("Received from '{}': {}", subscription, json);
            try {
                inventoryService.updateStock(jsonMapper.readValue(json, OrderPlacedEvent.class));
                message.ack();    // tell Pub/Sub: done, don't send it again
            } catch (Exception e) {
                log.error("Processing failed, will be redelivered", e);
                message.nack();   // tell Pub/Sub: failed, send it again later
            }
        });
        log.info("Listening on subscription '{}'", subscription);
    }
}
