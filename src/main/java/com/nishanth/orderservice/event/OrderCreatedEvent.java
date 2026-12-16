package com.nishanth.orderservice.event;

import java.util.UUID;

public record OrderCreatedEvent(
        UUID orderId,
        String productId,
        int quantity,
        String idempotencyKey
) {
}
