package com.nishanth.orderservice.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.nishanth.orderservice.event.InventoryReservationFailedEvent;
import com.nishanth.orderservice.event.InventoryReservedEvent;
import com.nishanth.orderservice.model.Inventory;
import com.nishanth.orderservice.model.OutboxEvent;
import com.nishanth.orderservice.model.ProcessedEvent;
import com.nishanth.orderservice.repository.InventoryRepository;
import com.nishanth.orderservice.repository.OutboxRepository;
import com.nishanth.orderservice.repository.ProcessedEventRepository;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class InventoryService {

    public enum ReservationOutcome {
        RESERVED,
        FAILED,
        DUPLICATE
    }

    private final InventoryRepository inventoryRepository;
    private final ProcessedEventRepository processedEventRepository;
    private final OutboxRepository outboxRepository;
    private final ObjectMapper objectMapper;
    private final ProductCacheService productCacheService;

    public InventoryService(
            InventoryRepository inventoryRepository,
            ProcessedEventRepository processedEventRepository,
            OutboxRepository outboxRepository,
            ObjectMapper objectMapper,
            ProductCacheService productCacheService) {
        this.inventoryRepository = inventoryRepository;
        this.processedEventRepository = processedEventRepository;
        this.outboxRepository = outboxRepository;
        this.objectMapper = objectMapper;
        this.productCacheService = productCacheService;
    }

    @Transactional
    public void reserve(String productId, int quantity) {
        if (quantity <= 0) {
            throw new IllegalArgumentException("Quantity must be at least 1");
        }

        Inventory inventory = inventoryRepository.findById(productId)
                .orElseThrow(() -> new IllegalArgumentException("Inventory not found for product: " + productId));

        if (inventory.getAvailableQuantity() < quantity) {
            throw new IllegalStateException("Insufficient stock for product: " + productId);
        }

        inventory.setAvailableQuantity(inventory.getAvailableQuantity() - quantity);
        inventoryRepository.save(inventory);
        productCacheService.evictAfterCommit(productId);
    }

    @Transactional
    public ReservationOutcome reserveForOrder(UUID orderId, String productId, int quantity) {
        String eventId = ProcessedEvent.orderCreatedEventId(orderId);
        int inserted = processedEventRepository.insertIfAbsent(
                eventId, OutboxEvent.EVENT_TYPE_ORDER_CREATED, Instant.now());
        if (inserted == 0) {
            return ReservationOutcome.DUPLICATE;
        }

        if (quantity <= 0) {
            saveFailureOutbox(orderId, "Quantity must be at least 1");
            return ReservationOutcome.FAILED;
        }

        Optional<Inventory> optionalInventory = inventoryRepository.findById(productId);
        if (optionalInventory.isEmpty()) {
            saveFailureOutbox(orderId, "Inventory not found for product: " + productId);
            return ReservationOutcome.FAILED;
        }

        Inventory inventory = optionalInventory.get();
        if (inventory.getAvailableQuantity() < quantity) {
            saveFailureOutbox(orderId, "Insufficient stock for product: " + productId);
            return ReservationOutcome.FAILED;
        }

        inventory.setAvailableQuantity(inventory.getAvailableQuantity() - quantity);
        inventoryRepository.save(inventory);

        saveReservedOutbox(orderId);
        productCacheService.evictAfterCommit(productId);
        return ReservationOutcome.RESERVED;
    }

    private void saveReservedOutbox(UUID orderId) {
        InventoryReservedEvent event = new InventoryReservedEvent(orderId);
        String payload = serializeEvent(event, orderId);
        outboxRepository.save(new OutboxEvent(
                orderId.toString(),
                OutboxEvent.EVENT_TYPE_INVENTORY_RESERVED,
                payload
        ));
    }

    private void saveFailureOutbox(UUID orderId, String reason) {
        InventoryReservationFailedEvent event = new InventoryReservationFailedEvent(orderId, reason);
        String payload = serializeEvent(event, orderId);
        outboxRepository.save(new OutboxEvent(
                orderId.toString(),
                OutboxEvent.EVENT_TYPE_INVENTORY_RESERVATION_FAILED,
                payload
        ));
    }

    private String serializeEvent(Object event, UUID orderId) {
        try {
            return objectMapper.writeValueAsString(event);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException(
                    "Failed to serialize " + event.getClass().getSimpleName() + " for orderId=" + orderId, ex);
        }
    }
}
