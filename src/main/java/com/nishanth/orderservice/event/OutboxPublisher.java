package com.nishanth.orderservice.event;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.nishanth.orderservice.model.OutboxEvent;
import com.nishanth.orderservice.repository.OutboxRepository;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);

    private record EventRoute(String topic, Class<?> payloadType) {
    }

    private final OutboxRepository outboxRepository;
    private final OrderEventProducer orderEventProducer;
    private final ObjectMapper objectMapper;
    private final Map<String, EventRoute> routes;

    public OutboxPublisher(
            OutboxRepository outboxRepository,
            OrderEventProducer orderEventProducer,
            ObjectMapper objectMapper,
            @Value("${app.kafka.topics.order-created}") String orderCreatedTopic,
            @Value("${app.kafka.topics.inventory-results}") String inventoryResultsTopic) {
        this.outboxRepository = outboxRepository;
        this.orderEventProducer = orderEventProducer;
        this.objectMapper = objectMapper;
        this.routes = Map.of(
                OutboxEvent.EVENT_TYPE_ORDER_CREATED,
                new EventRoute(orderCreatedTopic, OrderCreatedEvent.class),
                OutboxEvent.EVENT_TYPE_INVENTORY_RESERVED,
                new EventRoute(inventoryResultsTopic, InventoryReservedEvent.class),
                OutboxEvent.EVENT_TYPE_INVENTORY_RESERVATION_FAILED,
                new EventRoute(inventoryResultsTopic, InventoryReservationFailedEvent.class)
        );
    }

    @Scheduled(fixedDelayString = "${app.outbox.poll-delay-ms:1000}")
    public void publishPendingEvents() {
        List<OutboxEvent> pendingEvents = outboxRepository.findByPublishedAtIsNullOrderByCreatedAtAsc();
        for (OutboxEvent outboxEvent : pendingEvents) {
            EventRoute route = routes.get(outboxEvent.getEventType());
            if (route == null) {
                log.error("Unsupported outbox eventType={} for outboxId={}, aggregateId={}",
                        outboxEvent.getEventType(), outboxEvent.getId(), outboxEvent.getAggregateId());
                continue;
            }

            Object event;
            try {
                event = objectMapper.readValue(outboxEvent.getPayload(), route.payloadType());
            } catch (JsonProcessingException ex) {
                log.error("Failed to deserialize outbox payload for eventType={}, outboxId={}, aggregateId={}",
                        outboxEvent.getEventType(), outboxEvent.getId(), outboxEvent.getAggregateId(), ex);
                continue;
            }

            try {
                orderEventProducer.publish(route.topic(), outboxEvent.getAggregateId(), event);
            } catch (RuntimeException ex) {
                log.warn("Failed to publish eventType={}, outboxId={}, aggregateId={}; will retry on next poll: {}",
                        outboxEvent.getEventType(), outboxEvent.getId(), outboxEvent.getAggregateId(), ex.getMessage());
                break;
            }

            outboxEvent.markPublished(Instant.now());
            outboxRepository.save(outboxEvent);
            log.info("Marked eventType={}, outboxId={}, aggregateId={} as published",
                    outboxEvent.getEventType(), outboxEvent.getId(), outboxEvent.getAggregateId());
        }
    }
}
