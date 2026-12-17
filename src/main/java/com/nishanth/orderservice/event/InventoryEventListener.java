package com.nishanth.orderservice.event;

import com.nishanth.orderservice.service.InventoryService;
import java.util.ArrayList;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.BatchListenerFailedException;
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
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "inventoryBatchListenerContainerFactory"
    )
    public void handleOrderCreated(List<ConsumerRecord<String, OrderCreatedEvent>> records) {
        if (records == null || records.isEmpty()) {
            return;
        }

        try {
            List<InventoryService.OrderReservationRequest> requests = new ArrayList<>(records.size());
            for (ConsumerRecord<String, OrderCreatedEvent> record : records) {
                OrderCreatedEvent event = record.value();
                if (event == null
                        || event.orderId() == null
                        || event.productId() == null
                        || event.productId().isBlank()) {
                    throw new IllegalArgumentException(
                            "Invalid OrderCreatedEvent payload: orderId and productId are required");
                }
                requests.add(new InventoryService.OrderReservationRequest(
                        event.orderId(), event.productId(), event.quantity()));
            }

            List<InventoryService.ReservationOutcome> outcomes = inventoryService.reserveForOrders(requests);
            for (int i = 0; i < requests.size(); i++) {
                InventoryService.OrderReservationRequest request = requests.get(i);
                InventoryService.ReservationOutcome outcome = outcomes.get(i);
                switch (outcome) {
                    case RESERVED -> log.info("Reserved inventory for orderId={}, productId={}, quantity={}",
                            request.orderId(), request.productId(), request.quantity());
                    case FAILED -> log.warn("Inventory reservation failed for orderId={}, productId={}, quantity={}",
                            request.orderId(), request.productId(), request.quantity());
                    case DUPLICATE -> log.info("Duplicate OrderCreatedEvent ignored for orderId={}",
                            request.orderId());
                }
            }
        } catch (RuntimeException ex) {
            throw new BatchListenerFailedException("Failed to process OrderCreatedEvent batch", ex, 0);
        }
    }
}
