package com.nishanth.orderservice.event;

import static org.mockito.Mockito.verify;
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
}
