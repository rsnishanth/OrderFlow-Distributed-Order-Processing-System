package com.nishanth.orderservice.service;

import com.nishanth.orderservice.dto.CreateOrderRequest;
import com.nishanth.orderservice.dto.OrderResponse;
import com.nishanth.orderservice.exception.OrderNotFoundException;
import com.nishanth.orderservice.model.Order;
import com.nishanth.orderservice.model.OrderStatus;
import com.nishanth.orderservice.repository.OrderRepository;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class OrderService {

    private final OrderRepository orderRepository;

    public OrderService(OrderRepository orderRepository) {
        this.orderRepository = orderRepository;
    }

    @Transactional
    public OrderResponse createOrder(CreateOrderRequest request) {
        Order order = new Order(request.customerId(), request.productId(), request.quantity());
        order.setStatus(OrderStatus.PENDING);
        Order savedOrder = orderRepository.save(order);
        return OrderResponse.from(savedOrder);
    }

    @Transactional(readOnly = true)
    public OrderResponse getOrderById(UUID id) {
        Order order = orderRepository.findById(id)
                .orElseThrow(() -> new OrderNotFoundException(id));
        return OrderResponse.from(order);
    }
}
