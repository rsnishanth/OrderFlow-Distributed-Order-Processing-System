package com.nishanth.orderservice.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.nishanth.orderservice.dto.CreateOrderRequest;
import com.nishanth.orderservice.dto.OrderResponse;
import com.nishanth.orderservice.event.OrderCreatedEvent;
import com.nishanth.orderservice.exception.OrderNotFoundException;
import com.nishanth.orderservice.model.Order;
import com.nishanth.orderservice.model.OrderStatus;
import com.nishanth.orderservice.model.OutboxEvent;
import com.nishanth.orderservice.repository.OrderRepository;
import com.nishanth.orderservice.repository.OutboxRepository;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.test.util.ReflectionTestUtils;

@ExtendWith(MockitoExtension.class)
class OrderServiceTest {

    @Mock
    private OrderRepository orderRepository;

    @Mock
    private OutboxRepository outboxRepository;

    private final ObjectMapper objectMapper = new ObjectMapper();

    private OrderService orderService;

    @BeforeEach
    void setUp() {
        OrderPersistenceService orderPersistenceService =
                new OrderPersistenceService(orderRepository, outboxRepository, objectMapper);
        orderService = new OrderService(orderRepository, orderPersistenceService);
    }

    @Test
    void createOrder_savesOrderAndOutboxEventWithPendingStatus() throws Exception {
        UUID generatedId = UUID.randomUUID();
        String idempotencyKey = "idem-key-1";
        when(orderRepository.findByIdempotencyKey(idempotencyKey)).thenReturn(Optional.empty());
        when(orderRepository.saveAndFlush(any(Order.class))).thenAnswer(invocation -> {
            Order order = invocation.getArgument(0);
            ReflectionTestUtils.setField(order, "id", generatedId);
            return order;
        });

        CreateOrderRequest request = new CreateOrderRequest("cust-1", "prod-1", 4);
        OrderService.CreateOrderResult result = orderService.createOrder(request, idempotencyKey);

        ArgumentCaptor<Order> orderCaptor = ArgumentCaptor.forClass(Order.class);
        verify(orderRepository).saveAndFlush(orderCaptor.capture());
        Order savedEntity = orderCaptor.getValue();

        assertThat(savedEntity.getCustomerId()).isEqualTo("cust-1");
        assertThat(savedEntity.getProductId()).isEqualTo("prod-1");
        assertThat(savedEntity.getQuantity()).isEqualTo(4);
        assertThat(savedEntity.getIdempotencyKey()).isEqualTo(idempotencyKey);
        assertThat(savedEntity.getStatus()).isEqualTo(OrderStatus.PENDING);

        ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxRepository).save(outboxCaptor.capture());
        OutboxEvent outboxEvent = outboxCaptor.getValue();
        assertThat(outboxEvent.getAggregateId()).isEqualTo(generatedId.toString());
        assertThat(outboxEvent.getEventType()).isEqualTo(OutboxEvent.EVENT_TYPE_ORDER_CREATED);
        assertThat(outboxEvent.getPublishedAt()).isNull();

        OrderCreatedEvent payloadEvent = objectMapper.readValue(outboxEvent.getPayload(), OrderCreatedEvent.class);
        assertThat(payloadEvent.orderId()).isEqualTo(generatedId);
        assertThat(payloadEvent.productId()).isEqualTo("prod-1");
        assertThat(payloadEvent.quantity()).isEqualTo(4);
        assertThat(payloadEvent.idempotencyKey()).isEqualTo(idempotencyKey);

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

        verify(orderRepository, never()).saveAndFlush(any(Order.class));
        verify(outboxRepository, never()).save(any(OutboxEvent.class));
        assertThat(result.created()).isFalse();
        assertThat(result.order().id()).isEqualTo(existingId);
        assertThat(result.order().customerId()).isEqualTo("cust-1");
        assertThat(result.order().productId()).isEqualTo("prod-1");
        assertThat(result.order().quantity()).isEqualTo(4);
        assertThat(result.order().status()).isEqualTo(OrderStatus.PENDING);
    }

    @Test
    void createOrder_whenUniqueConstraintRaces_reloadsAndWritesNoOutboxEvent() {
        UUID existingId = UUID.randomUUID();
        String idempotencyKey = "idem-key-race";
        Order existingOrder = new Order("cust-1", "prod-1", 4, idempotencyKey);
        ReflectionTestUtils.setField(existingOrder, "id", existingId);

        when(orderRepository.findByIdempotencyKey(idempotencyKey))
                .thenReturn(Optional.empty())
                .thenReturn(Optional.of(existingOrder));
        when(orderRepository.saveAndFlush(any(Order.class)))
                .thenThrow(new DataIntegrityViolationException("duplicate key"));

        CreateOrderRequest request = new CreateOrderRequest("cust-1", "prod-1", 4);
        OrderService.CreateOrderResult result = orderService.createOrder(request, idempotencyKey);

        verify(outboxRepository, never()).save(any(OutboxEvent.class));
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

    @Test
    void confirmOrder_whenPending_transitionsToConfirmedAndReturnsTrue() {
        UUID orderId = UUID.randomUUID();
        when(orderRepository.updateStatusIfCurrent(orderId, OrderStatus.PENDING, OrderStatus.CONFIRMED))
                .thenReturn(1);

        boolean updated = orderService.confirmOrder(orderId);

        assertThat(updated).isTrue();
        verify(orderRepository).updateStatusIfCurrent(orderId, OrderStatus.PENDING, OrderStatus.CONFIRMED);
        verify(orderRepository, never()).findById(orderId);
    }

    @Test
    void cancelOrder_whenPending_transitionsToCancelledAndReturnsTrue() {
        UUID orderId = UUID.randomUUID();
        when(orderRepository.updateStatusIfCurrent(orderId, OrderStatus.PENDING, OrderStatus.CANCELLED))
                .thenReturn(1);

        boolean updated = orderService.cancelOrder(orderId, "Insufficient stock for product: prod-1");

        assertThat(updated).isTrue();
        verify(orderRepository).updateStatusIfCurrent(orderId, OrderStatus.PENDING, OrderStatus.CANCELLED);
        verify(orderRepository, never()).findById(orderId);
    }

    @Test
    void confirmOrder_whenAlreadyTerminal_isIdempotentNoOpAndReturnsFalse() {
        UUID orderId = UUID.randomUUID();
        Order confirmedOrder = new Order("cust-1", "prod-1", 1, "idem-term-1");
        confirmedOrder.setStatus(OrderStatus.CONFIRMED);
        when(orderRepository.updateStatusIfCurrent(orderId, OrderStatus.PENDING, OrderStatus.CONFIRMED))
                .thenReturn(0);
        when(orderRepository.findById(orderId)).thenReturn(Optional.of(confirmedOrder));

        boolean updated = orderService.confirmOrder(orderId);

        assertThat(updated).isFalse();
        assertThat(confirmedOrder.getStatus()).isEqualTo(OrderStatus.CONFIRMED);
    }

    @Test
    void cancelOrder_whenAlreadyConfirmed_doesNotOverwriteTerminalStateAndReturnsFalse() {
        UUID orderId = UUID.randomUUID();
        Order confirmedOrder = new Order("cust-1", "prod-1", 1, "idem-term-2");
        confirmedOrder.setStatus(OrderStatus.CONFIRMED);
        when(orderRepository.updateStatusIfCurrent(orderId, OrderStatus.PENDING, OrderStatus.CANCELLED))
                .thenReturn(0);
        when(orderRepository.findById(orderId)).thenReturn(Optional.of(confirmedOrder));

        boolean updated = orderService.cancelOrder(orderId, "Late failure");

        assertThat(updated).isFalse();
        assertThat(confirmedOrder.getStatus()).isEqualTo(OrderStatus.CONFIRMED);
    }

    @Test
    void cancelOrder_whenOrderNotFound_returnsFalseWithoutThrowing() {
        UUID orderId = UUID.randomUUID();
        when(orderRepository.updateStatusIfCurrent(orderId, OrderStatus.PENDING, OrderStatus.CANCELLED))
                .thenReturn(0);
        when(orderRepository.findById(orderId)).thenReturn(Optional.empty());

        boolean updated = orderService.cancelOrder(orderId, "Inventory not found");

        assertThat(updated).isFalse();
    }
}
