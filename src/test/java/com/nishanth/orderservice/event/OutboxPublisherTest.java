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

    @Mock
    private OutboxRepository outboxRepository;

    @Mock
    private OrderEventProducer orderEventProducer;

    private final ObjectMapper objectMapper = new ObjectMapper();

    private OutboxPublisher outboxPublisher;

    @BeforeEach
    void setUp() {
        outboxPublisher = new OutboxPublisher(outboxRepository, orderEventProducer, objectMapper);
    }

    @Test
    void publishPendingEvents_publishesInOrderAndMarksPublishedAtAfterAck() throws Exception {
        OrderCreatedEvent firstEvent = new OrderCreatedEvent(UUID.randomUUID(), "prod-1", 2, "idem-1");
        OrderCreatedEvent secondEvent = new OrderCreatedEvent(UUID.randomUUID(), "prod-2", 5, "idem-2");

        OutboxEvent firstRow = new OutboxEvent(
                firstEvent.orderId().toString(),
                OutboxEvent.EVENT_TYPE_ORDER_CREATED,
                objectMapper.writeValueAsString(firstEvent)
        );
        OutboxEvent secondRow = new OutboxEvent(
                secondEvent.orderId().toString(),
                OutboxEvent.EVENT_TYPE_ORDER_CREATED,
                objectMapper.writeValueAsString(secondEvent)
        );

        when(outboxRepository.findByPublishedAtIsNullOrderByCreatedAtAsc())
                .thenReturn(List.of(firstRow, secondRow));

        outboxPublisher.publishPendingEvents();

        InOrder order = inOrder(orderEventProducer, outboxRepository);
        order.verify(orderEventProducer).publishOrderCreated(firstEvent);
        order.verify(outboxRepository).save(firstRow);
        order.verify(orderEventProducer).publishOrderCreated(secondEvent);
        order.verify(outboxRepository).save(secondRow);

        assertThat(firstRow.getPublishedAt()).isNotNull();
        assertThat(secondRow.getPublishedAt()).isNotNull();
    }

    @Test
    void publishPendingEvents_whenKafkaSendFails_leavesPublishedAtNullAndStopsBatch() throws Exception {
        OrderCreatedEvent firstEvent = new OrderCreatedEvent(UUID.randomUUID(), "prod-1", 2, "idem-1");
        OrderCreatedEvent secondEvent = new OrderCreatedEvent(UUID.randomUUID(), "prod-2", 5, "idem-2");

        OutboxEvent firstRow = new OutboxEvent(
                firstEvent.orderId().toString(),
                OutboxEvent.EVENT_TYPE_ORDER_CREATED,
                objectMapper.writeValueAsString(firstEvent)
        );
        OutboxEvent secondRow = new OutboxEvent(
                secondEvent.orderId().toString(),
                OutboxEvent.EVENT_TYPE_ORDER_CREATED,
                objectMapper.writeValueAsString(secondEvent)
        );

        when(outboxRepository.findByPublishedAtIsNullOrderByCreatedAtAsc())
                .thenReturn(List.of(firstRow, secondRow));
        doThrow(new IllegalStateException("Kafka broker unavailable"))
                .when(orderEventProducer).publishOrderCreated(firstEvent);

        outboxPublisher.publishPendingEvents();

        verify(orderEventProducer).publishOrderCreated(firstEvent);
        verify(orderEventProducer, never()).publishOrderCreated(secondEvent);
        verify(outboxRepository, never()).save(any(OutboxEvent.class));
        assertThat(firstRow.getPublishedAt()).isNull();
        assertThat(secondRow.getPublishedAt()).isNull();
    }

    @Test
    void publishPendingEvents_whenSecondEventFails_keepsFirstPublishedAndLeavesSecondUnpublished() throws Exception {
        OrderCreatedEvent firstEvent = new OrderCreatedEvent(UUID.randomUUID(), "prod-1", 2, "idem-1");
        OrderCreatedEvent secondEvent = new OrderCreatedEvent(UUID.randomUUID(), "prod-2", 5, "idem-2");

        OutboxEvent firstRow = new OutboxEvent(
                firstEvent.orderId().toString(),
                OutboxEvent.EVENT_TYPE_ORDER_CREATED,
                objectMapper.writeValueAsString(firstEvent)
        );
        OutboxEvent secondRow = new OutboxEvent(
                secondEvent.orderId().toString(),
                OutboxEvent.EVENT_TYPE_ORDER_CREATED,
                objectMapper.writeValueAsString(secondEvent)
        );

        when(outboxRepository.findByPublishedAtIsNullOrderByCreatedAtAsc())
                .thenReturn(List.of(firstRow, secondRow));
        doNothing().when(orderEventProducer).publishOrderCreated(firstEvent);
        doThrow(new IllegalStateException("Kafka timeout"))
                .when(orderEventProducer).publishOrderCreated(secondEvent);

        outboxPublisher.publishPendingEvents();

        verify(outboxRepository).save(firstRow);
        verify(outboxRepository, never()).save(secondRow);
        assertThat(firstRow.getPublishedAt()).isNotNull();
        assertThat(secondRow.getPublishedAt()).isNull();
    }
}
