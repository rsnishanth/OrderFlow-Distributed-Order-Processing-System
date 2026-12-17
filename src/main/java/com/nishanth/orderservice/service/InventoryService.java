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
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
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

    public record OrderReservationRequest(UUID orderId, String productId, int quantity) {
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

    @Transactional
    public List<ReservationOutcome> reserveForOrders(List<OrderReservationRequest> requests) {
        if (requests == null || requests.isEmpty()) {
            return List.of();
        }

        ReservationOutcome[] outcomes = new ReservationOutcome[requests.size()];
        Set<UUID> seenOrderIds = new HashSet<>();
        List<Integer> candidateIndices = new ArrayList<>(requests.size());
        List<String> candidateEventIds = new ArrayList<>(requests.size());

        for (int i = 0; i < requests.size(); i++) {
            OrderReservationRequest request = requests.get(i);
            if (!seenOrderIds.add(request.orderId())) {
                outcomes[i] = ReservationOutcome.DUPLICATE;
            } else {
                candidateIndices.add(i);
                candidateEventIds.add(ProcessedEvent.orderCreatedEventId(request.orderId()));
            }
        }

        Set<String> existingEventIds = processedEventRepository.findExistingEventIds(candidateEventIds);
        List<Integer> nonDuplicateIndices = new ArrayList<>(candidateIndices.size());
        Set<String> productIdsToLoad = new LinkedHashSet<>();

        for (int index : candidateIndices) {
            OrderReservationRequest request = requests.get(index);
            String eventId = ProcessedEvent.orderCreatedEventId(request.orderId());
            if (existingEventIds.contains(eventId)) {
                outcomes[index] = ReservationOutcome.DUPLICATE;
            } else {
                nonDuplicateIndices.add(index);
                if (request.quantity() > 0) {
                    productIdsToLoad.add(request.productId());
                }
            }
        }

        if (nonDuplicateIndices.isEmpty()) {
            return List.of(outcomes);
        }

        Map<String, Inventory> inventoryByProductId = new HashMap<>();
        if (!productIdsToLoad.isEmpty()) {
            for (Inventory inventory : inventoryRepository.findAllById(productIdsToLoad)) {
                inventoryByProductId.put(inventory.getId(), inventory);
            }
        }

        List<ProcessedEvent> newProcessedEvents = new ArrayList<>(nonDuplicateIndices.size());
        List<OutboxEvent> newOutboxEvents = new ArrayList<>(nonDuplicateIndices.size());
        Map<String, Inventory> modifiedInventories = new LinkedHashMap<>();

        for (int index : nonDuplicateIndices) {
            OrderReservationRequest request = requests.get(index);
            UUID orderId = request.orderId();
            String productId = request.productId();
            int quantity = request.quantity();
            String eventId = ProcessedEvent.orderCreatedEventId(orderId);

            newProcessedEvents.add(new ProcessedEvent(eventId, OutboxEvent.EVENT_TYPE_ORDER_CREATED));

            if (quantity <= 0) {
                newOutboxEvents.add(buildFailureOutbox(orderId, "Quantity must be at least 1"));
                outcomes[index] = ReservationOutcome.FAILED;
                continue;
            }

            Inventory inventory = inventoryByProductId.get(productId);
            if (inventory == null) {
                newOutboxEvents.add(buildFailureOutbox(orderId, "Inventory not found for product: " + productId));
                outcomes[index] = ReservationOutcome.FAILED;
                continue;
            }

            if (inventory.getAvailableQuantity() < quantity) {
                newOutboxEvents.add(buildFailureOutbox(orderId, "Insufficient stock for product: " + productId));
                outcomes[index] = ReservationOutcome.FAILED;
                continue;
            }

            inventory.setAvailableQuantity(inventory.getAvailableQuantity() - quantity);
            modifiedInventories.put(productId, inventory);
            newOutboxEvents.add(buildReservedOutbox(orderId));
            outcomes[index] = ReservationOutcome.RESERVED;
        }

        processedEventRepository.saveAll(newProcessedEvents);
        if (!modifiedInventories.isEmpty()) {
            inventoryRepository.saveAll(modifiedInventories.values());
        }
        outboxRepository.saveAll(newOutboxEvents);

        for (String productId : modifiedInventories.keySet()) {
            productCacheService.evictAfterCommit(productId);
        }

        return List.of(outcomes);
    }

    private OutboxEvent buildReservedOutbox(UUID orderId) {
        InventoryReservedEvent event = new InventoryReservedEvent(orderId);
        String payload = serializeEvent(event, orderId);
        return new OutboxEvent(
                orderId.toString(),
                OutboxEvent.EVENT_TYPE_INVENTORY_RESERVED,
                payload
        );
    }

    private OutboxEvent buildFailureOutbox(UUID orderId, String reason) {
        InventoryReservationFailedEvent event = new InventoryReservationFailedEvent(orderId, reason);
        String payload = serializeEvent(event, orderId);
        return new OutboxEvent(
                orderId.toString(),
                OutboxEvent.EVENT_TYPE_INVENTORY_RESERVATION_FAILED,
                payload
        );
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
