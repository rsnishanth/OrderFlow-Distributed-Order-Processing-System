package com.nishanth.orderservice.event;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.nishanth.orderservice.model.OutboxEvent;
import com.nishanth.orderservice.repository.OutboxRepository;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class OutboxPublisherTest {

    private static final String ORDER_CREATED_TOPIC = "orders.created";
    private static final String INVENTORY_RESULTS_TOPIC = "inventory.results";

    @Mock
    private OutboxRepository outboxRepository;

    @Mock
    private OrderEventProducer orderEventProducer;

    private final ObjectMapper objectMapper = new ObjectMapper();

    private OutboxPublisher outboxPublisher;

    @BeforeEach
    void setUp() {
        outboxPublisher = new OutboxPublisher(
                outboxRepository,
                orderEventProducer,
                objectMapper,
                ORDER_CREATED_TOPIC,
                INVENTORY_RESULTS_TOPIC
        );
    }

    @Test
    void publishPendingEvents_routesEachEventTypeToExpectedTopicAndMarksPublishedAtAfterAck() throws Exception {
        OrderCreatedEvent createdEvent = new OrderCreatedEvent(UUID.randomUUID(), "prod-1", 2, "idem-1");
        InventoryReservedEvent reservedEvent = new InventoryReservedEvent(UUID.randomUUID());
        InventoryReservationFailedEvent failedEvent =
                new InventoryReservationFailedEvent(UUID.randomUUID(), "Insufficient stock for product: prod-2");

        OutboxEvent createdRow = new OutboxEvent(
                createdEvent.orderId().toString(),
                OutboxEvent.EVENT_TYPE_ORDER_CREATED,
                objectMapper.writeValueAsString(createdEvent)
        );
        OutboxEvent reservedRow = new OutboxEvent(
                reservedEvent.orderId().toString(),
                OutboxEvent.EVENT_TYPE_INVENTORY_RESERVED,
                objectMapper.writeValueAsString(reservedEvent)
        );
        OutboxEvent failedRow = new OutboxEvent(
                failedEvent.orderId().toString(),
                OutboxEvent.EVENT_TYPE_INVENTORY_RESERVATION_FAILED,
                objectMapper.writeValueAsString(failedEvent)
        );

        when(outboxRepository.findByPublishedAtIsNullOrderByCreatedAtAsc())
                .thenReturn(List.of(createdRow, reservedRow, failedRow));

        outboxPublisher.publishPendingEvents();

        InOrder order = inOrder(orderEventProducer, outboxRepository);
        order.verify(orderEventProducer).publish(ORDER_CREATED_TOPIC, createdEvent.orderId().toString(), createdEvent);
        order.verify(outboxRepository).save(createdRow);
        order.verify(orderEventProducer).publish(
                INVENTORY_RESULTS_TOPIC, reservedEvent.orderId().toString(), reservedEvent);
        order.verify(outboxRepository).save(reservedRow);
        order.verify(orderEventProducer).publish(
                INVENTORY_RESULTS_TOPIC, failedEvent.orderId().toString(), failedEvent);
        order.verify(outboxRepository).save(failedRow);

        assertThat(createdRow.getPublishedAt()).isNotNull();
        assertThat(reservedRow.getPublishedAt()).isNotNull();
        assertThat(failedRow.getPublishedAt()).isNotNull();
    }

    @Test
    void publishPendingEvents_whenKafkaSendFails_leavesPublishedAtNullAndStopsBatch() throws Exception {
        OrderCreatedEvent firstEvent = new OrderCreatedEvent(UUID.randomUUID(), "prod-1", 2, "idem-1");
        InventoryReservedEvent secondEvent = new InventoryReservedEvent(UUID.randomUUID());

        OutboxEvent firstRow = new OutboxEvent(
                firstEvent.orderId().toString(),
                OutboxEvent.EVENT_TYPE_ORDER_CREATED,
                objectMapper.writeValueAsString(firstEvent)
        );
        OutboxEvent secondRow = new OutboxEvent(
                secondEvent.orderId().toString(),
                OutboxEvent.EVENT_TYPE_INVENTORY_RESERVED,
                objectMapper.writeValueAsString(secondEvent)
        );

        when(outboxRepository.findByPublishedAtIsNullOrderByCreatedAtAsc())
                .thenReturn(List.of(firstRow, secondRow));
        doThrow(new IllegalStateException("Kafka broker unavailable"))
                .when(orderEventProducer).publish(ORDER_CREATED_TOPIC, firstEvent.orderId().toString(), firstEvent);

        outboxPublisher.publishPendingEvents();

        verify(orderEventProducer).publish(ORDER_CREATED_TOPIC, firstEvent.orderId().toString(), firstEvent);
        verify(orderEventProducer, never()).publish(
                INVENTORY_RESULTS_TOPIC, secondEvent.orderId().toString(), secondEvent);
        verify(outboxRepository, never()).save(any(OutboxEvent.class));
        assertThat(firstRow.getPublishedAt()).isNull();
        assertThat(secondRow.getPublishedAt()).isNull();
    }

    @Test
    void publishPendingEvents_whenSecondEventFails_keepsFirstPublishedAndLeavesSecondUnpublished() throws Exception {
        OrderCreatedEvent firstEvent = new OrderCreatedEvent(UUID.randomUUID(), "prod-1", 2, "idem-1");
        InventoryReservationFailedEvent secondEvent =
                new InventoryReservationFailedEvent(UUID.randomUUID(), "Inventory not found for product: prod-2");

        OutboxEvent firstRow = new OutboxEvent(
                firstEvent.orderId().toString(),
                OutboxEvent.EVENT_TYPE_ORDER_CREATED,
                objectMapper.writeValueAsString(firstEvent)
        );
        OutboxEvent secondRow = new OutboxEvent(
                secondEvent.orderId().toString(),
                OutboxEvent.EVENT_TYPE_INVENTORY_RESERVATION_FAILED,
                objectMapper.writeValueAsString(secondEvent)
        );

        when(outboxRepository.findByPublishedAtIsNullOrderByCreatedAtAsc())
                .thenReturn(List.of(firstRow, secondRow));
        doNothing().when(orderEventProducer)
                .publish(ORDER_CREATED_TOPIC, firstEvent.orderId().toString(), firstEvent);
        doThrow(new IllegalStateException("Kafka timeout"))
                .when(orderEventProducer)
                .publish(INVENTORY_RESULTS_TOPIC, secondEvent.orderId().toString(), secondEvent);

        outboxPublisher.publishPendingEvents();

        verify(outboxRepository).save(firstRow);
        verify(outboxRepository, never()).save(secondRow);
        assertThat(firstRow.getPublishedAt()).isNotNull();
        assertThat(secondRow.getPublishedAt()).isNull();
    }

    @Test
    void publishPendingEvents_skipsUnsupportedEventTypeAndPublishesNextValidEvent() throws Exception {
        OutboxEvent unknownRow = new OutboxEvent(UUID.randomUUID().toString(), "UnknownEvent", "{}");
        InventoryReservedEvent validEvent = new InventoryReservedEvent(UUID.randomUUID());
        OutboxEvent validRow = new OutboxEvent(
                validEvent.orderId().toString(),
                OutboxEvent.EVENT_TYPE_INVENTORY_RESERVED,
                objectMapper.writeValueAsString(validEvent)
        );

        when(outboxRepository.findByPublishedAtIsNullOrderByCreatedAtAsc())
                .thenReturn(List.of(unknownRow, validRow));

        outboxPublisher.publishPendingEvents();

        verify(orderEventProducer).publish(INVENTORY_RESULTS_TOPIC, validEvent.orderId().toString(), validEvent);
        verify(outboxRepository, never()).save(unknownRow);
        verify(outboxRepository).save(validRow);
        assertThat(unknownRow.getPublishedAt()).isNull();
        assertThat(validRow.getPublishedAt()).isNotNull();
    }
}
