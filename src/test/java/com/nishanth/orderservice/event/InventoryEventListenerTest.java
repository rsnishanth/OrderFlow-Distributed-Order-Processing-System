package com.nishanth.orderservice.event;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.nishanth.orderservice.service.InventoryService;
import com.nishanth.orderservice.service.InventoryService.OrderReservationRequest;
import com.nishanth.orderservice.service.InventoryService.ReservationOutcome;
import java.util.List;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.orm.ObjectOptimisticLockingFailureException;

@ExtendWith(MockitoExtension.class)
class InventoryEventListenerTest {

    private static final String TOPIC = "orders.created";

    @Mock
    private InventoryService inventoryService;

    @InjectMocks
    private InventoryEventListener inventoryEventListener;

    @Test
    void handleOrderCreated_callsInventoryServiceReserveForOrdersInPartitionOrder() {
        UUID orderId1 = UUID.randomUUID();
        UUID orderId2 = UUID.randomUUID();
        List<ConsumerRecord<String, OrderCreatedEvent>> records = List.of(
                record(0L, new OrderCreatedEvent(orderId1, "prod-1", 3, "idem-1")),
                record(1L, new OrderCreatedEvent(orderId2, "prod-2", 2, "idem-2"))
        );
        List<OrderReservationRequest> expectedRequests = List.of(
                new OrderReservationRequest(orderId1, "prod-1", 3),
                new OrderReservationRequest(orderId2, "prod-2", 2)
        );
        when(inventoryService.reserveForOrders(expectedRequests))
                .thenReturn(List.of(ReservationOutcome.RESERVED, ReservationOutcome.RESERVED));

        inventoryEventListener.handleOrderCreated(records);

        verify(inventoryService).reserveForOrders(expectedRequests);
    }

    @Test
    void handleOrderCreated_whenBatchIsEmpty_doesNotCallInventoryService() {
        assertThatCode(() -> inventoryEventListener.handleOrderCreated(List.of()))
                .doesNotThrowAnyException();

        verifyNoInteractions(inventoryService);
    }

    @Test
    void handleOrderCreated_whenDuplicateEventAlreadyProcessed_completesNormally() {
        UUID orderId = UUID.randomUUID();
        List<OrderReservationRequest> expectedRequests = List.of(
                new OrderReservationRequest(orderId, "prod-1", 3)
        );
        when(inventoryService.reserveForOrders(expectedRequests))
                .thenReturn(List.of(ReservationOutcome.DUPLICATE));

        assertThatCode(() -> inventoryEventListener.handleOrderCreated(
                List.of(record(0L, new OrderCreatedEvent(orderId, "prod-1", 3, "idem-dup")))))
                .doesNotThrowAnyException();

        verify(inventoryService).reserveForOrders(expectedRequests);
    }

    @Test
    void handleOrderCreated_whenReservationFails_completesNormally() {
        UUID orderId = UUID.randomUUID();
        List<OrderReservationRequest> expectedRequests = List.of(
                new OrderReservationRequest(orderId, "prod-1", 10)
        );
        when(inventoryService.reserveForOrders(expectedRequests))
                .thenReturn(List.of(ReservationOutcome.FAILED));

        assertThatCode(() -> inventoryEventListener.handleOrderCreated(
                List.of(record(0L, new OrderCreatedEvent(orderId, "prod-1", 10, "idem-2")))))
                .doesNotThrowAnyException();

        verify(inventoryService).reserveForOrders(expectedRequests);
    }

    @Test
    void handleOrderCreated_whenOptimisticLockingFails_propagatesBatchListenerFailedExceptionAtIndex0() {
        UUID orderId = UUID.randomUUID();
        List<OrderReservationRequest> expectedRequests = List.of(
                new OrderReservationRequest(orderId, "prod-1", 2)
        );
        doThrow(new ObjectOptimisticLockingFailureException("Inventory", "prod-1"))
                .when(inventoryService).reserveForOrders(expectedRequests);

        assertThatThrownBy(() -> inventoryEventListener.handleOrderCreated(
                List.of(record(0L, new OrderCreatedEvent(orderId, "prod-1", 2, "idem-4")))))
                .isInstanceOf(BatchListenerFailedException.class)
                .satisfies(ex -> {
                    BatchListenerFailedException batchEx = (BatchListenerFailedException) ex;
                    assertThat(batchEx.getIndex()).isEqualTo(0);
                    assertThat(batchEx.getCause()).isInstanceOf(ObjectOptimisticLockingFailureException.class);
                });
    }

    @Test
    void handleOrderCreated_whenDataIntegrityViolationOccurs_propagatesBatchListenerFailedExceptionAtIndex0() {
        UUID orderId = UUID.randomUUID();
        List<OrderReservationRequest> expectedRequests = List.of(
                new OrderReservationRequest(orderId, "prod-1", 3)
        );
        doThrow(new DataIntegrityViolationException("duplicate processed event"))
                .when(inventoryService).reserveForOrders(expectedRequests);

        assertThatThrownBy(() -> inventoryEventListener.handleOrderCreated(
                List.of(record(0L, new OrderCreatedEvent(orderId, "prod-1", 3, "idem-race")))))
                .isInstanceOf(BatchListenerFailedException.class)
                .satisfies(ex -> {
                    BatchListenerFailedException batchEx = (BatchListenerFailedException) ex;
                    assertThat(batchEx.getIndex()).isEqualTo(0);
                    assertThat(batchEx.getCause()).isInstanceOf(DataIntegrityViolationException.class);
                });
    }

    @Test
    void handleOrderCreated_whenPayloadIsNull_throwsBatchListenerFailedExceptionAtIndex0WithoutCallingService() {
        assertThatThrownBy(() -> inventoryEventListener.handleOrderCreated(List.of(record(0L, null))))
                .isInstanceOf(BatchListenerFailedException.class)
                .satisfies(ex -> {
                    BatchListenerFailedException batchEx = (BatchListenerFailedException) ex;
                    assertThat(batchEx.getIndex()).isEqualTo(0);
                    assertThat(batchEx.getCause())
                            .isInstanceOf(IllegalArgumentException.class)
                            .hasMessageContaining("orderId");
                });

        verifyNoInteractions(inventoryService);
    }

    @Test
    void handleOrderCreated_whenOrderIdIsNull_throwsBatchListenerFailedExceptionAtIndex0WithoutCallingService() {
        OrderCreatedEvent event = new OrderCreatedEvent(null, "prod-1", 2, "idem-null-order");

        assertThatThrownBy(() -> inventoryEventListener.handleOrderCreated(List.of(record(0L, event))))
                .isInstanceOf(BatchListenerFailedException.class)
                .satisfies(ex -> {
                    BatchListenerFailedException batchEx = (BatchListenerFailedException) ex;
                    assertThat(batchEx.getIndex()).isEqualTo(0);
                    assertThat(batchEx.getCause())
                            .isInstanceOf(IllegalArgumentException.class)
                            .hasMessageContaining("orderId");
                });

        verifyNoInteractions(inventoryService);
    }

    @Test
    void handleOrderCreated_whenProductIdIsBlank_throwsBatchListenerFailedExceptionAtIndex0WithoutCallingService() {
        OrderCreatedEvent event = new OrderCreatedEvent(UUID.randomUUID(), "  ", 2, "idem-blank-product");

        assertThatThrownBy(() -> inventoryEventListener.handleOrderCreated(List.of(record(0L, event))))
                .isInstanceOf(BatchListenerFailedException.class)
                .satisfies(ex -> {
                    BatchListenerFailedException batchEx = (BatchListenerFailedException) ex;
                    assertThat(batchEx.getIndex()).isEqualTo(0);
                    assertThat(batchEx.getCause())
                            .isInstanceOf(IllegalArgumentException.class)
                            .hasMessageContaining("productId");
                });

        verifyNoInteractions(inventoryService);
    }

    private ConsumerRecord<String, OrderCreatedEvent> record(long offset, OrderCreatedEvent event) {
        String key = event != null && event.orderId() != null ? event.orderId().toString() : "key-" + offset;
        return new ConsumerRecord<>(TOPIC, 0, offset, key, event);
    }
}
