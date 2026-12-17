package com.nishanth.orderservice.event;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.nishanth.orderservice.service.OrderService;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class OrderStatusListenerTest {

    @Mock
    private OrderService orderService;

    @InjectMocks
    private OrderStatusListener orderStatusListener;

    @Test
    void handleInventoryReserved_confirmsOrder() {
        UUID orderId = UUID.randomUUID();
        when(orderService.confirmOrder(orderId)).thenReturn(true);

        orderStatusListener.handleInventoryReserved(new InventoryReservedEvent(orderId));

        verify(orderService).confirmOrder(orderId);
    }

    @Test
    void handleInventoryReservationFailed_cancelsOrderWithReason() {
        UUID orderId = UUID.randomUUID();
        String reason = "Insufficient stock for product: prod-1";
        when(orderService.cancelOrder(orderId, reason)).thenReturn(true);

        orderStatusListener.handleInventoryReservationFailed(
                new InventoryReservationFailedEvent(orderId, reason));

        verify(orderService).cancelOrder(orderId, reason);
    }

    @Test
    void handleInventoryReserved_whenOrderIdIsNull_throwsIllegalArgumentExceptionWithoutCallingService() {
        assertThatThrownBy(() -> orderStatusListener.handleInventoryReserved(new InventoryReservedEvent(null)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("orderId");

        verifyNoInteractions(orderService);
    }

    @Test
    void handleInventoryReservationFailed_whenOrderIdIsNull_throwsIllegalArgumentExceptionWithoutCallingService() {
        assertThatThrownBy(() -> orderStatusListener.handleInventoryReservationFailed(
                new InventoryReservationFailedEvent(null, "Insufficient stock")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("orderId");

        verifyNoInteractions(orderService);
    }

    @Test
    void handleUnsupportedPayload_throwsIllegalArgumentExceptionWithoutCallingService() {
        OrderCreatedEvent wrongEvent = new OrderCreatedEvent(UUID.randomUUID(), "prod-1", 1, "idem-wrong");

        assertThatThrownBy(() -> orderStatusListener.handleUnsupportedPayload(wrongEvent))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Unsupported payload type");

        verifyNoInteractions(orderService);
    }
}
