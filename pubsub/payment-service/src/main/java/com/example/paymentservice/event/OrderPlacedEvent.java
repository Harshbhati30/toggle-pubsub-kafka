package com.example.paymentservice.event;

/** Payment's own copy of the message shape (must match what order-service publishes). */
public record OrderPlacedEvent(String orderId, String customerId, String item, int quantity, double amount) {
}
