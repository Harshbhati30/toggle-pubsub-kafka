package com.example.paymentservice.messaging;

import com.example.paymentservice.event.OrderPlacedEvent;
import com.example.paymentservice.service.PaymentService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/** The only class that knows about Kafka: the CONSUMER in consumer group payment-group. */
@Component
public class PaymentConsumer {

    private static final Logger log = LoggerFactory.getLogger(PaymentConsumer.class);

    private final JsonMapper jsonMapper;
    private final PaymentService paymentService;

    public PaymentConsumer(JsonMapper jsonMapper, PaymentService paymentService) {
        this.jsonMapper = jsonMapper;
        this.paymentService = paymentService;
    }

    /** Kafka calls this method for every message on the topic. */
    @KafkaListener(topics = "${kafka.topic}", groupId = "${kafka.consumer.group}")
    public void consume(String json) {
        log.info("Consumed: {}", json);
        paymentService.processPayment(jsonMapper.readValue(json, OrderPlacedEvent.class));
    }
}
