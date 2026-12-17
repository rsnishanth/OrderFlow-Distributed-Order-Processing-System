package com.nishanth.orderservice.event;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.nishanth.orderservice.model.OutboxEvent;
import com.nishanth.orderservice.repository.OutboxRepository;
import java.time.Instant;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);

    private final OutboxRepository outboxRepository;
    private final OrderEventProducer orderEventProducer;
    private final ObjectMapper objectMapper;

    public OutboxPublisher(
            OutboxRepository outboxRepository,
            OrderEventProducer orderEventProducer,
            ObjectMapper objectMapper) {
        this.outboxRepository = outboxRepository;
        this.orderEventProducer = orderEventProducer;
        this.objectMapper = objectMapper;
    }

    @Scheduled(fixedDelayString = "${app.outbox.poll-delay-ms:1000}")
    public void publishPendingEvents() {
        List<OutboxEvent> pendingEvents = outboxRepository.findByPublishedAtIsNullOrderByCreatedAtAsc();
        for (OutboxEvent outboxEvent : pendingEvents) {
            if (!OutboxEvent.EVENT_TYPE_ORDER_CREATED.equals(outboxEvent.getEventType())) {
                log.error("Unsupported outbox eventType={} for outboxId={}, aggregateId={}",
                        outboxEvent.getEventType(), outboxEvent.getId(), outboxEvent.getAggregateId());
                continue;
            }

            OrderCreatedEvent event;
            try {
                event = objectMapper.readValue(outboxEvent.getPayload(), OrderCreatedEvent.class);
            } catch (JsonProcessingException ex) {
                log.error("Failed to deserialize outbox payload for outboxId={}, aggregateId={}",
                        outboxEvent.getId(), outboxEvent.getAggregateId(), ex);
                continue;
            }

            try {
                orderEventProducer.publishOrderCreated(event);
            } catch (RuntimeException ex) {
                log.warn("Failed to publish outboxId={}, aggregateId={}; will retry on next poll: {}",
                        outboxEvent.getId(), outboxEvent.getAggregateId(), ex.getMessage());
                break;
            }

            outboxEvent.markPublished(Instant.now());
            outboxRepository.save(outboxEvent);
            log.info("Marked outboxId={}, aggregateId={} as published",
                    outboxEvent.getId(), outboxEvent.getAggregateId());
        }
    }
}
