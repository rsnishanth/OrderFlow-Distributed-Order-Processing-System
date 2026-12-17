package com.nishanth.orderservice.event;

import java.util.UUID;

public record InventoryReservedEvent(
        UUID orderId
) {
}
