package com.example.orderservice.controller;

import com.example.orderservice.event.OrderPlacedEvent;
import com.example.orderservice.messaging.OrderEventPublisher;
import java.util.UUID;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class OrderController {

    /** What the caller sends us. */
    public record OrderRequest(String customerId, String item, int quantity, double amount) {}

    private final OrderEventPublisher publisher;

    public OrderController(OrderEventPublisher publisher) {
        this.publisher = publisher;
    }

    @PostMapping("/orders")
    public String placeOrder(@RequestBody OrderRequest request) {
        OrderPlacedEvent event = new OrderPlacedEvent(UUID.randomUUID().toString(),
                request.customerId(), request.item(), request.quantity(), request.amount());
        publisher.publish(event);
        return "Order placed: " + event.orderId();
    }
}
