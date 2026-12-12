package com.example.notificationservice.service;

import com.example.notificationservice.event.OrderPlacedEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

/** The real work of this service. Knows nothing about Pub/Sub. */
@Service
public class NotificationService {

    private static final Logger log = LoggerFactory.getLogger(NotificationService.class);

    public void sendConfirmation(OrderPlacedEvent event) {
        log.info("Sending confirmation to customer {} for order {}", event.customerId(), event.orderId());
    }
}
