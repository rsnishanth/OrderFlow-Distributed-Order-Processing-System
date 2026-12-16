package com.nishanth.orderservice.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.nishanth.orderservice.dto.CreateOrderRequest;
import com.nishanth.orderservice.dto.OrderResponse;
import com.nishanth.orderservice.exception.OrderNotFoundException;
import com.nishanth.orderservice.model.Order;
import com.nishanth.orderservice.model.OrderStatus;
import com.nishanth.orderservice.repository.OrderRepository;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class OrderServiceTest {

    @Mock
    private OrderRepository orderRepository;

    @InjectMocks
    private OrderService orderService;

    @Test
    void createOrder_savesWithPendingStatusAndReturnsDto() {
        UUID generatedId = UUID.randomUUID();
        when(orderRepository.save(any(Order.class))).thenAnswer(invocation -> {
            Order order = invocation.getArgument(0);
            order.setId(generatedId);
            return order;
        });

        CreateOrderRequest request = new CreateOrderRequest("cust-1", "prod-1", 4);
        OrderResponse response = orderService.createOrder(request);

        ArgumentCaptor<Order> orderCaptor = ArgumentCaptor.forClass(Order.class);
        verify(orderRepository).save(orderCaptor.capture());
        Order savedEntity = orderCaptor.getValue();

        assertThat(savedEntity.getCustomerId()).isEqualTo("cust-1");
        assertThat(savedEntity.getProductId()).isEqualTo("prod-1");
        assertThat(savedEntity.getQuantity()).isEqualTo(4);
        assertThat(savedEntity.getStatus()).isEqualTo(OrderStatus.PENDING);

        assertThat(response.id()).isEqualTo(generatedId);
        assertThat(response.customerId()).isEqualTo("cust-1");
        assertThat(response.productId()).isEqualTo("prod-1");
        assertThat(response.quantity()).isEqualTo(4);
        assertThat(response.status()).isEqualTo(OrderStatus.PENDING);
    }

    @Test
    void getOrderById_whenFound_returnsDto() {
        UUID orderId = UUID.randomUUID();
        Order order = new Order("cust-2", "prod-2", 1);
        order.setId(orderId);
        when(orderRepository.findById(orderId)).thenReturn(Optional.of(order));

        OrderResponse response = orderService.getOrderById(orderId);

        assertThat(response.id()).isEqualTo(orderId);
        assertThat(response.customerId()).isEqualTo("cust-2");
        assertThat(response.productId()).isEqualTo("prod-2");
        assertThat(response.quantity()).isEqualTo(1);
        assertThat(response.status()).isEqualTo(OrderStatus.PENDING);
    }

    @Test
    void getOrderById_whenNotFound_throwsOrderNotFoundException() {
        UUID orderId = UUID.randomUUID();
        when(orderRepository.findById(orderId)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> orderService.getOrderById(orderId))
                .isInstanceOf(OrderNotFoundException.class)
                .hasMessage("Order not found with id: " + orderId);
    }
}
