package com.nishanth.orderservice.event;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.nishanth.orderservice.service.InventoryService;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.orm.ObjectOptimisticLockingFailureException;

@ExtendWith(MockitoExtension.class)
class InventoryEventListenerTest {

    @Mock
    private InventoryService inventoryService;

    @InjectMocks
    private InventoryEventListener inventoryEventListener;

    @Test
    void handleOrderCreated_callsInventoryServiceReserveForOrder() {
        UUID orderId = UUID.randomUUID();
        OrderCreatedEvent event = new OrderCreatedEvent(orderId, "prod-1", 3, "idem-1");
        when(inventoryService.reserveForOrder(orderId, "prod-1", 3))
                .thenReturn(InventoryService.ReservationOutcome.RESERVED);

        inventoryEventListener.handleOrderCreated(event);

        verify(inventoryService).reserveForOrder(orderId, "prod-1", 3);
    }

    @Test
    void handleOrderCreated_whenDuplicateEventAlreadyProcessed_completesNormally() {
        UUID orderId = UUID.randomUUID();
        OrderCreatedEvent event = new OrderCreatedEvent(orderId, "prod-1", 3, "idem-dup");
        when(inventoryService.reserveForOrder(orderId, "prod-1", 3))
                .thenReturn(InventoryService.ReservationOutcome.DUPLICATE);

        assertThatCode(() -> inventoryEventListener.handleOrderCreated(event))
                .doesNotThrowAnyException();

        verify(inventoryService).reserveForOrder(orderId, "prod-1", 3);
    }

    @Test
    void handleOrderCreated_whenConcurrentDuplicateThrowsDataIntegrityViolation_doesNotRethrow() {
        UUID orderId = UUID.randomUUID();
        OrderCreatedEvent event = new OrderCreatedEvent(orderId, "prod-1", 3, "idem-race");
        doThrow(new DataIntegrityViolationException("duplicate processed event"))
                .when(inventoryService).reserveForOrder(orderId, "prod-1", 3);

        assertThatCode(() -> inventoryEventListener.handleOrderCreated(event))
                .doesNotThrowAnyException();

        verify(inventoryService).reserveForOrder(orderId, "prod-1", 3);
    }

    @Test
    void handleOrderCreated_whenReservationFails_completesNormally() {
        UUID orderId = UUID.randomUUID();
        OrderCreatedEvent event = new OrderCreatedEvent(orderId, "prod-1", 10, "idem-2");
        when(inventoryService.reserveForOrder(orderId, "prod-1", 10))
                .thenReturn(InventoryService.ReservationOutcome.FAILED);

        assertThatCode(() -> inventoryEventListener.handleOrderCreated(event))
                .doesNotThrowAnyException();

        verify(inventoryService).reserveForOrder(orderId, "prod-1", 10);
    }

    @Test
    void handleOrderCreated_whenOptimisticLockingFails_propagatesExceptionForRetry() {
        UUID orderId = UUID.randomUUID();
        OrderCreatedEvent event = new OrderCreatedEvent(orderId, "prod-1", 2, "idem-4");
        doThrow(new ObjectOptimisticLockingFailureException("Inventory", "prod-1"))
                .when(inventoryService).reserveForOrder(orderId, "prod-1", 2);

        assertThatThrownBy(() -> inventoryEventListener.handleOrderCreated(event))
                .isInstanceOf(ObjectOptimisticLockingFailureException.class);
    }

    @Test
    void handleOrderCreated_whenOrderIdIsNull_throwsIllegalArgumentExceptionWithoutCallingService() {
        OrderCreatedEvent event = new OrderCreatedEvent(null, "prod-1", 2, "idem-null-order");

        assertThatThrownBy(() -> inventoryEventListener.handleOrderCreated(event))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("orderId");

        verifyNoInteractions(inventoryService);
    }

    @Test
    void handleOrderCreated_whenProductIdIsBlank_throwsIllegalArgumentExceptionWithoutCallingService() {
        OrderCreatedEvent event = new OrderCreatedEvent(UUID.randomUUID(), "  ", 2, "idem-blank-product");

        assertThatThrownBy(() -> inventoryEventListener.handleOrderCreated(event))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("productId");

        verifyNoInteractions(inventoryService);
    }
}
