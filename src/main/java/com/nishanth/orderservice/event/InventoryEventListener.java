package com.nishanth.orderservice.event;

import com.nishanth.orderservice.service.InventoryService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class InventoryEventListener {

    private static final Logger log = LoggerFactory.getLogger(InventoryEventListener.class);

    private final InventoryService inventoryService;

    public InventoryEventListener(InventoryService inventoryService) {
        this.inventoryService = inventoryService;
    }

    @KafkaListener(
            topics = "${app.kafka.topics.order-created}",
            groupId = "${spring.kafka.consumer.group-id}"
    )
    public void handleOrderCreated(OrderCreatedEvent event) {
        if (event == null
                || event.orderId() == null
                || event.productId() == null
                || event.productId().isBlank()) {
            throw new IllegalArgumentException("Invalid OrderCreatedEvent payload: orderId and productId are required");
        }
        log.info("Received OrderCreatedEvent for orderId={}, productId={}, quantity={}, idempotencyKey={}",
                event.orderId(), event.productId(), event.quantity(), event.idempotencyKey());
        try {
            InventoryService.ReservationOutcome outcome = inventoryService.reserveForOrder(
                    event.orderId(), event.productId(), event.quantity());
            switch (outcome) {
                case RESERVED -> log.info("Reserved inventory for orderId={}, productId={}, quantity={}",
                        event.orderId(), event.productId(), event.quantity());
                case FAILED -> log.warn("Inventory reservation failed for orderId={}, productId={}, quantity={}",
                        event.orderId(), event.productId(), event.quantity());
                case DUPLICATE -> log.info("Duplicate OrderCreatedEvent ignored for orderId={}", event.orderId());
            }
        } catch (DataIntegrityViolationException ex) {
            log.info("Concurrent duplicate OrderCreatedEvent ignored for orderId={}", event.orderId());
        }
    }
}
