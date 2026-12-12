package com.example.orderservice.messaging;

import com.example.orderservice.event.OrderPlacedEvent;
import com.google.cloud.spring.pubsub.core.PubSubTemplate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/** The only class that knows about Pub/Sub: publishes ORDER_PLACED to the topic. */
@Component
public class OrderPublisher {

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

    public void publish(OrderPlacedEvent event) {
        String json = jsonMapper.writeValueAsString(event);   // event -> JSON text
        pubSubTemplate.publish(topic, json);                   // send to the topic
        log.info("Published to topic '{}': {}", topic, json);
    }
}
