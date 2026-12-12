package com.example.paymentservice.service;

import com.example.paymentservice.event.OrderPlacedEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

/** The real work of this service. Knows nothing about Pub/Sub. */
@Service
public class PaymentService {

    private static final Logger log = LoggerFactory.getLogger(PaymentService.class);

    public void processPayment(OrderPlacedEvent event) {
        log.info("Charging customer {} amount {} for order {}", event.customerId(), event.amount(), event.orderId());
    }
}
