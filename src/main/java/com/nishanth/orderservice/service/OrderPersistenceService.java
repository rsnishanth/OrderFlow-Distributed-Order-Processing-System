package com.nishanth.orderservice.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.nishanth.orderservice.event.OrderCreatedEvent;
import com.nishanth.orderservice.model.Order;
import com.nishanth.orderservice.model.OutboxEvent;
import com.nishanth.orderservice.repository.OrderRepository;
import com.nishanth.orderservice.repository.OutboxRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class OrderPersistenceService {

    private final OrderRepository orderRepository;
    private final OutboxRepository outboxRepository;
    private final ObjectMapper objectMapper;

    public OrderPersistenceService(
            OrderRepository orderRepository,
            OutboxRepository outboxRepository,
            ObjectMapper objectMapper) {
        this.orderRepository = orderRepository;
        this.outboxRepository = outboxRepository;
        this.objectMapper = objectMapper;
    }

    @Transactional
    public Order persistOrderWithOutbox(Order order) {
        Order savedOrder = orderRepository.saveAndFlush(order);

        OrderCreatedEvent event = new OrderCreatedEvent(
                savedOrder.getId(),
                savedOrder.getProductId(),
                savedOrder.getQuantity(),
                savedOrder.getIdempotencyKey()
        );
        String payload = serializeEvent(event);

        OutboxEvent outboxEvent = new OutboxEvent(
                savedOrder.getId().toString(),
                OutboxEvent.EVENT_TYPE_ORDER_CREATED,
                payload
        );
        outboxRepository.save(outboxEvent);

        return savedOrder;
    }

    private String serializeEvent(OrderCreatedEvent event) {
        try {
            return objectMapper.writeValueAsString(event);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException(
                    "Failed to serialize OrderCreatedEvent for orderId=" + event.orderId(), ex);
        }
    }
}
