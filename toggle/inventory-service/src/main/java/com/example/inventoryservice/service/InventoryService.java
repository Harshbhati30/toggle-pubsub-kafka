package com.example.inventoryservice.service;

import com.example.inventoryservice.event.OrderPlacedEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

/** The real work of this service. Knows nothing about Pub/Sub. */
@Service
public class InventoryService {

    private static final Logger log = LoggerFactory.getLogger(InventoryService.class);

    public void updateStock(OrderPlacedEvent event) {
        log.info("Reducing stock of {} by {} for order {}", event.item(), event.quantity(), event.orderId());
    }
}
