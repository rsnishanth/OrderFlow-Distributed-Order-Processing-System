package com.nishanth.orderservice.event;

import java.util.UUID;

public record InventoryReservationFailedEvent(
        UUID orderId,
        String reason
) {
}
