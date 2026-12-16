package com.nishanth.orderservice.service;

import com.nishanth.orderservice.dto.CreateOrderRequest;
import com.nishanth.orderservice.dto.OrderResponse;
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

    public OrderService(OrderRepository orderRepository) {
        this.orderRepository = orderRepository;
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

        try {
            Order savedOrder = orderRepository.save(order);
            return new CreateOrderResult(OrderResponse.from(savedOrder), true);
        } catch (DataIntegrityViolationException ex) {
            Order reloadedOrder = orderRepository.findByIdempotencyKey(normalizedKey)
                    .orElseThrow(() -> ex);
            return new CreateOrderResult(OrderResponse.from(reloadedOrder), false);
        }
    }

    @Transactional(readOnly = true)
    public OrderResponse getOrderById(UUID id) {
        Order order = orderRepository.findById(id)
                .orElseThrow(() -> new OrderNotFoundException(id));
        return OrderResponse.from(order);
    }
}
