package com.example.orderservice.messaging;

import com.example.orderservice.event.OrderPlacedEvent;

/**
 * The only thing the rest of order-service knows about messaging.
 * Implemented by OrderProducer (Kafka) and OrderPublisher (Pub/Sub). Exactly one is active.
 */
public interface OrderEventPublisher {
    void publish(OrderPlacedEvent event);
}
