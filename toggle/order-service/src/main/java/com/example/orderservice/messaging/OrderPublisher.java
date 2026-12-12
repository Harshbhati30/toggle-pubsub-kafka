package com.example.orderservice.messaging;

import com.example.orderservice.event.OrderPlacedEvent;
import com.google.cloud.spring.pubsub.core.PubSubTemplate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/** Pub/Sub adapter (profile "pubsub"): publishes ORDER_PLACED to the topic. */
@Component
@Profile("pubsub")
public class OrderPublisher implements OrderEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(OrderPublisher.class);

    private final PubSubTemplate pubSubTemplate;
    private final JsonMapper jsonMapper;
    private final String topic;

    public OrderPublisher(PubSubTemplate pubSubTemplate, JsonMapper jsonMapper,
                          @Value("${gcp.pubsub.topic}") String topic) {
        this.pubSubTemplate = pubSubTemplate;
        this.jsonMapper = jsonMapper;
        this.topic = topic;
    }

    @Override
    public void publish(OrderPlacedEvent event) {
        String json = jsonMapper.writeValueAsString(event);   // event -> JSON text
        pubSubTemplate.publish(topic, json);                   // send to the topic
        log.info("Published to topic '{}': {}", topic, json);
    }
}
