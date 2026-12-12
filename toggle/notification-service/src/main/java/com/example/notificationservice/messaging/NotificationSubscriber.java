package com.example.notificationservice.messaging;

import com.example.notificationservice.event.OrderPlacedEvent;
import com.example.notificationservice.service.NotificationService;
import com.google.cloud.spring.pubsub.core.PubSubTemplate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.annotation.Profile;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/** Pub/Sub adapter (profile "pubsub"): the SUBSCRIBER listening on notification-sub. */
@Component
@Profile("pubsub")
public class NotificationSubscriber {

    private static final Logger log = LoggerFactory.getLogger(NotificationSubscriber.class);

    private final PubSubTemplate pubSubTemplate;
    private final JsonMapper jsonMapper;
    private final NotificationService notificationService;
    private final String subscription;

    public NotificationSubscriber(PubSubTemplate pubSubTemplate, JsonMapper jsonMapper,
                             NotificationService notificationService,
                             @Value("${gcp.pubsub.subscription}") String subscription) {
        this.pubSubTemplate = pubSubTemplate;
        this.jsonMapper = jsonMapper;
        this.notificationService = notificationService;
        this.subscription = subscription;
    }

    /** Starts listening once the application has fully started. */
    @EventListener(ApplicationReadyEvent.class)
    public void startListening() {
        pubSubTemplate.subscribe(subscription, message -> {
            String json = message.getPubsubMessage().getData().toStringUtf8();
            log.info("Received from '{}': {}", subscription, json);
            try {
                notificationService.sendConfirmation(jsonMapper.readValue(json, OrderPlacedEvent.class));
                message.ack();    // tell Pub/Sub: done, don't send it again
            } catch (Exception e) {
                log.error("Processing failed, will be redelivered", e);
                message.nack();   // tell Pub/Sub: failed, send it again later
            }
        });
        log.info("Listening on subscription '{}'", subscription);
    }
}
