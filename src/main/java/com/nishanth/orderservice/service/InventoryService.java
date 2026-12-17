package com.nishanth.orderservice.service;

import com.nishanth.orderservice.model.Inventory;
import com.nishanth.orderservice.model.OutboxEvent;
import com.nishanth.orderservice.model.ProcessedEvent;
import com.nishanth.orderservice.repository.InventoryRepository;
import com.nishanth.orderservice.repository.ProcessedEventRepository;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class InventoryService {

    private final InventoryRepository inventoryRepository;
    private final ProcessedEventRepository processedEventRepository;

    public InventoryService(
            InventoryRepository inventoryRepository,
            ProcessedEventRepository processedEventRepository) {
        this.inventoryRepository = inventoryRepository;
        this.processedEventRepository = processedEventRepository;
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
    }

    @Transactional
    public boolean reserveForOrder(UUID orderId, String productId, int quantity) {
        String eventId = ProcessedEvent.orderCreatedEventId(orderId);
        if (processedEventRepository.existsById(eventId)) {
            return false;
        }

        processedEventRepository.saveAndFlush(new ProcessedEvent(eventId, OutboxEvent.EVENT_TYPE_ORDER_CREATED));
        reserve(productId, quantity);
        return true;
    }
}
