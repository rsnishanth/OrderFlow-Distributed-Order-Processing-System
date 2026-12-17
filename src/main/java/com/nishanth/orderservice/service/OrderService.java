package com.nishanth.orderservice.service;

import com.nishanth.orderservice.dto.CreateOrderRequest;
import com.nishanth.orderservice.dto.OrderResponse;
import com.nishanth.orderservice.exception.OrderNotFoundException;
import com.nishanth.orderservice.model.Order;
import com.nishanth.orderservice.model.OrderStatus;
import com.nishanth.orderservice.repository.OrderRepository;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class OrderService {

    private static final Logger log = LoggerFactory.getLogger(OrderService.class);

    public record CreateOrderResult(OrderResponse order, boolean created) {
    }

    private final OrderRepository orderRepository;
    private final OrderPersistenceService orderPersistenceService;

    public OrderService(OrderRepository orderRepository, OrderPersistenceService orderPersistenceService) {
        this.orderRepository = orderRepository;
        this.orderPersistenceService = orderPersistenceService;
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
            savedOrder = orderPersistenceService.persistOrderWithOutbox(order);
        } catch (DataIntegrityViolationException ex) {
            Order reloadedOrder = orderRepository.findByIdempotencyKey(normalizedKey)
                    .orElseThrow(() -> ex);
            return new CreateOrderResult(OrderResponse.from(reloadedOrder), false);
        }

        return new CreateOrderResult(OrderResponse.from(savedOrder), true);
    }

    @Transactional(readOnly = true)
    public OrderResponse getOrderById(UUID id) {
        Order order = orderRepository.findById(id)
                .orElseThrow(() -> new OrderNotFoundException(id));
        return OrderResponse.from(order);
    }

    @Transactional
    public boolean confirmOrder(UUID orderId) {
        return transitionPendingOrder(orderId, OrderStatus.CONFIRMED, null);
    }

    @Transactional
    public boolean cancelOrder(UUID orderId, String reason) {
        return transitionPendingOrder(orderId, OrderStatus.CANCELLED, reason);
    }

    private boolean transitionPendingOrder(UUID orderId, OrderStatus targetStatus, String reason) {
        int updated = orderRepository.updateStatusIfCurrent(orderId, OrderStatus.PENDING, targetStatus);
        if (updated > 0) {
            if (reason != null && !reason.isBlank()) {
                log.info("Order {} transitioned from PENDING to {} (reason={})", orderId, targetStatus, reason);
            } else {
                log.info("Order {} transitioned from PENDING to {}", orderId, targetStatus);
            }
            return true;
        }

        Optional<Order> existingOrder = orderRepository.findById(orderId);
        if (existingOrder.isPresent()) {
            log.info("Ignoring transition to {} for orderId={} because current status is {}",
                    targetStatus, orderId, existingOrder.get().getStatus());
        } else {
            log.warn("Ignoring transition to {} because orderId={} was not found", targetStatus, orderId);
        }
        return false;
    }
}
