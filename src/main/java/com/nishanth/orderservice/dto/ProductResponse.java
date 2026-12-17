package com.nishanth.orderservice.dto;

import com.nishanth.orderservice.model.Inventory;

public record ProductResponse(
        String productId,
        int availableQuantity
) {
    public static ProductResponse from(Inventory inventory) {
        return new ProductResponse(inventory.getId(), inventory.getAvailableQuantity());
    }
}
