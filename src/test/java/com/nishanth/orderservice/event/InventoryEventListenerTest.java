package com.nishanth.orderservice.event;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;

import com.nishanth.orderservice.service.InventoryService;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.orm.ObjectOptimisticLockingFailureException;

@ExtendWith(MockitoExtension.class)
class InventoryEventListenerTest {

    @Mock
    private InventoryService inventoryService;

    @InjectMocks
    private InventoryEventListener inventoryEventListener;

    @Test
    void handleOrderCreated_callsInventoryServiceReserve() {
        OrderCreatedEvent event = new OrderCreatedEvent(UUID.randomUUID(), "prod-1", 3, "idem-1");

        inventoryEventListener.handleOrderCreated(event);

        verify(inventoryService).reserve("prod-1", 3);
    }

    @Test
    void handleOrderCreated_whenInsufficientStock_doesNotRethrow() {
        OrderCreatedEvent event = new OrderCreatedEvent(UUID.randomUUID(), "prod-1", 10, "idem-2");
        doThrow(new IllegalStateException("Insufficient stock for product: prod-1"))
                .when(inventoryService).reserve("prod-1", 10);

        assertThatCode(() -> inventoryEventListener.handleOrderCreated(event))
                .doesNotThrowAnyException();

        verify(inventoryService).reserve("prod-1", 10);
    }

    @Test
    void handleOrderCreated_whenProductNotFound_doesNotRethrow() {
        OrderCreatedEvent event = new OrderCreatedEvent(UUID.randomUUID(), "missing-prod", 1, "idem-3");
        doThrow(new IllegalArgumentException("Inventory not found for product: missing-prod"))
                .when(inventoryService).reserve("missing-prod", 1);

        assertThatCode(() -> inventoryEventListener.handleOrderCreated(event))
                .doesNotThrowAnyException();

        verify(inventoryService).reserve("missing-prod", 1);
    }

    @Test
    void handleOrderCreated_whenOptimisticLockingFails_propagatesExceptionForRetry() {
        OrderCreatedEvent event = new OrderCreatedEvent(UUID.randomUUID(), "prod-1", 2, "idem-4");
        doThrow(new ObjectOptimisticLockingFailureException("Inventory", "prod-1"))
                .when(inventoryService).reserve("prod-1", 2);

        assertThatThrownBy(() -> inventoryEventListener.handleOrderCreated(event))
                .isInstanceOf(ObjectOptimisticLockingFailureException.class);
    }
}
