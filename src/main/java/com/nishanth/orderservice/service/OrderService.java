package com.nishanth.orderservice.service;

import com.nishanth.orderservice.dto.CreateOrderRequest;
import com.nishanth.orderservice.dto.OrderResponse;
import com.nishanth.orderservice.event.OrderCreatedEvent;
import com.nishanth.orderservice.event.OrderEventProducer;
import com.nishanth.orderservice.exception.OrderNotFoundException;
import com.nishanth.orderservice.model.Order;
import com.nishanth.orderservice.model.OrderStatus;
import com.nishanth.orderservice.repository.OrderRepository;
import java.util.Optional;
import java.util.UUID;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class OrderService {

    public record CreateOrderResult(OrderResponse order, boolean created) {
    }

    private final OrderRepository orderRepository;
    private final OrderEventProducer orderEventProducer;

    public OrderService(OrderRepository orderRepository, OrderEventProducer orderEventProducer) {
        this.orderRepository = orderRepository;
        this.orderEventProducer = orderEventProducer;
    }

    public CreateOrderResult createOrder(CreateOrderRequest request, String idempotencyKey) {
        if (idempotencyKey == null || idempotencyKey.isBlank()) {
            throw new IllegalArgumentException("Idempotency-Key header must not be blank");
        }
        String normalizedKey = idempotencyKey.trim();

        Optional<Order> existingOrder = orderRepository.findByIdempotencyKey(normalizedKey);
        if (existingOrder.isPresent()) {
            return new CreateOrderResult(OrderResponse.from(existingOrder.get()), false);
        }

        Order order = new Order(
                request.customerId(),
                request.productId(),
                request.quantity(),
                normalizedKey
        );
        order.setStatus(OrderStatus.PENDING);

        Order savedOrder;
        try {
            savedOrder = orderRepository.save(order);
        } catch (DataIntegrityViolationException ex) {
            Order reloadedOrder = orderRepository.findByIdempotencyKey(normalizedKey)
                    .orElseThrow(() -> ex);
            return new CreateOrderResult(OrderResponse.from(reloadedOrder), false);
        }

        orderEventProducer.publishOrderCreated(new OrderCreatedEvent(
                savedOrder.getId(),
                savedOrder.getProductId(),
                savedOrder.getQuantity(),
                savedOrder.getIdempotencyKey()
        ));
        return new CreateOrderResult(OrderResponse.from(savedOrder), true);
    }

    @Transactional(readOnly = true)
    public OrderResponse getOrderById(UUID id) {
        Order order = orderRepository.findById(id)
                .orElseThrow(() -> new OrderNotFoundException(id));
        return OrderResponse.from(order);
    }
}
