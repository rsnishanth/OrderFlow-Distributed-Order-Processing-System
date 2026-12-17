package com.nishanth.orderservice.event;

import com.nishanth.orderservice.service.OrderService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@KafkaListener(
        topics = "${app.kafka.topics.inventory-results}",
        groupId = "${app.kafka.consumer.order-status-group-id}"
)
public class OrderStatusListener {

    private static final Logger log = LoggerFactory.getLogger(OrderStatusListener.class);

    private final OrderService orderService;

    public OrderStatusListener(OrderService orderService) {
        this.orderService = orderService;
    }

    @KafkaHandler
    public void handleInventoryReserved(InventoryReservedEvent event) {
        if (event == null || event.orderId() == null) {
            throw new IllegalArgumentException("Invalid InventoryReservedEvent payload: orderId is required");
        }
        log.info("Received InventoryReservedEvent for orderId={}", event.orderId());
        orderService.confirmOrder(event.orderId());
    }

    @KafkaHandler
    public void handleInventoryReservationFailed(InventoryReservationFailedEvent event) {
        if (event == null || event.orderId() == null) {
            throw new IllegalArgumentException("Invalid InventoryReservationFailedEvent payload: orderId is required");
        }
        log.info("Received InventoryReservationFailedEvent for orderId={}, reason={}",
                event.orderId(), event.reason());
        orderService.cancelOrder(event.orderId(), event.reason());
    }

    @KafkaHandler(isDefault = true)
    public void handleUnsupportedPayload(Object payload) {
        String payloadType = payload == null ? "null" : payload.getClass().getName();
        throw new IllegalArgumentException("Unsupported payload type on inventory.results: " + payloadType);
    }
}
