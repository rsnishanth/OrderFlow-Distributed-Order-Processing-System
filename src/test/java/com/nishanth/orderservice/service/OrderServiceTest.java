package com.nishanth.orderservice.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.test.util.ReflectionTestUtils;

@ExtendWith(MockitoExtension.class)
class OrderServiceTest {

    @Mock
    private OrderRepository orderRepository;

    @Mock
    private OrderEventProducer orderEventProducer;

    @InjectMocks
    private OrderService orderService;

    @Test
    void createOrder_savesWithPendingStatusAndReturnsCreatedResult() {
        UUID generatedId = UUID.randomUUID();
        String idempotencyKey = "idem-key-1";
        when(orderRepository.findByIdempotencyKey(idempotencyKey)).thenReturn(Optional.empty());
        when(orderRepository.save(any(Order.class))).thenAnswer(invocation -> {
            Order order = invocation.getArgument(0);
            ReflectionTestUtils.setField(order, "id", generatedId);
            return order;
        });

        CreateOrderRequest request = new CreateOrderRequest("cust-1", "prod-1", 4);
        OrderService.CreateOrderResult result = orderService.createOrder(request, idempotencyKey);

        ArgumentCaptor<Order> orderCaptor = ArgumentCaptor.forClass(Order.class);
        verify(orderRepository).save(orderCaptor.capture());
        Order savedEntity = orderCaptor.getValue();

        assertThat(savedEntity.getCustomerId()).isEqualTo("cust-1");
        assertThat(savedEntity.getProductId()).isEqualTo("prod-1");
        assertThat(savedEntity.getQuantity()).isEqualTo(4);
        assertThat(savedEntity.getIdempotencyKey()).isEqualTo(idempotencyKey);
        assertThat(savedEntity.getStatus()).isEqualTo(OrderStatus.PENDING);

        ArgumentCaptor<OrderCreatedEvent> eventCaptor = ArgumentCaptor.forClass(OrderCreatedEvent.class);
        verify(orderEventProducer).publishOrderCreated(eventCaptor.capture());
        OrderCreatedEvent publishedEvent = eventCaptor.getValue();
        assertThat(publishedEvent.orderId()).isEqualTo(generatedId);
        assertThat(publishedEvent.productId()).isEqualTo("prod-1");
        assertThat(publishedEvent.quantity()).isEqualTo(4);
        assertThat(publishedEvent.idempotencyKey()).isEqualTo(idempotencyKey);

        assertThat(result.created()).isTrue();
        OrderResponse response = result.order();
        assertThat(response.id()).isEqualTo(generatedId);
        assertThat(response.customerId()).isEqualTo("cust-1");
        assertThat(response.productId()).isEqualTo("prod-1");
        assertThat(response.quantity()).isEqualTo(4);
        assertThat(response.status()).isEqualTo(OrderStatus.PENDING);
    }

    @Test
    void createOrder_withDuplicateKey_returnsExistingOrderAndSavesNothingNew() {
        UUID existingId = UUID.randomUUID();
        String idempotencyKey = "idem-key-dup";
        Order existingOrder = new Order("cust-1", "prod-1", 4, idempotencyKey);
        ReflectionTestUtils.setField(existingOrder, "id", existingId);

        when(orderRepository.findByIdempotencyKey(idempotencyKey)).thenReturn(Optional.of(existingOrder));

        CreateOrderRequest request = new CreateOrderRequest("cust-1", "prod-1", 4);
        OrderService.CreateOrderResult result = orderService.createOrder(request, idempotencyKey);

        verify(orderRepository, never()).save(any(Order.class));
        verify(orderEventProducer, never()).publishOrderCreated(any(OrderCreatedEvent.class));
        assertThat(result.created()).isFalse();
        assertThat(result.order().id()).isEqualTo(existingId);
        assertThat(result.order().customerId()).isEqualTo("cust-1");
        assertThat(result.order().productId()).isEqualTo("prod-1");
        assertThat(result.order().quantity()).isEqualTo(4);
        assertThat(result.order().status()).isEqualTo(OrderStatus.PENDING);
    }

    @Test
    void createOrder_whenUniqueConstraintRaces_reloadsAndReturnsExistingOrder() {
        UUID existingId = UUID.randomUUID();
        String idempotencyKey = "idem-key-race";
        Order existingOrder = new Order("cust-1", "prod-1", 4, idempotencyKey);
        ReflectionTestUtils.setField(existingOrder, "id", existingId);

        when(orderRepository.findByIdempotencyKey(idempotencyKey))
                .thenReturn(Optional.empty())
                .thenReturn(Optional.of(existingOrder));
        when(orderRepository.save(any(Order.class)))
                .thenThrow(new DataIntegrityViolationException("duplicate key"));

        CreateOrderRequest request = new CreateOrderRequest("cust-1", "prod-1", 4);
        OrderService.CreateOrderResult result = orderService.createOrder(request, idempotencyKey);

        verify(orderEventProducer, never()).publishOrderCreated(any(OrderCreatedEvent.class));
        assertThat(result.created()).isFalse();
        assertThat(result.order().id()).isEqualTo(existingId);
    }

    @Test
    void getOrderById_whenFound_returnsDto() {
        UUID orderId = UUID.randomUUID();
        Order order = new Order("cust-2", "prod-2", 1, "idem-key-2");
        ReflectionTestUtils.setField(order, "id", orderId);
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
