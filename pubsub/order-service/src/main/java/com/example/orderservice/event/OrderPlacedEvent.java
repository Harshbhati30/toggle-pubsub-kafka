package com.example.orderservice.event;

/** The message that travels through the topic. Sent as JSON. */
public record OrderPlacedEvent(String orderId, String customerId, String item, int quantity, double amount) {
}
