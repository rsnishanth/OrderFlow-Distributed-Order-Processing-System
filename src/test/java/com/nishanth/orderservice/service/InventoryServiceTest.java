package com.nishanth.orderservice.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.nishanth.orderservice.event.InventoryReservationFailedEvent;
import com.nishanth.orderservice.event.InventoryReservedEvent;
import com.nishanth.orderservice.model.Inventory;
import com.nishanth.orderservice.model.OutboxEvent;
import com.nishanth.orderservice.model.ProcessedEvent;
import com.nishanth.orderservice.repository.InventoryRepository;
import com.nishanth.orderservice.repository.OutboxRepository;
import com.nishanth.orderservice.repository.ProcessedEventRepository;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class InventoryServiceTest {

    @Mock
    private InventoryRepository inventoryRepository;

    @Mock
    private ProcessedEventRepository processedEventRepository;

    @Mock
    private OutboxRepository outboxRepository;

    @Mock
    private ProductCacheService productCacheService;

    private final ObjectMapper objectMapper = new ObjectMapper();

    private InventoryService inventoryService;

    @BeforeEach
    void setUp() {
        inventoryService = new InventoryService(
                inventoryRepository,
                processedEventRepository,
                outboxRepository,
                objectMapper,
                productCacheService
        );
    }

    @Test
    void reserve_whenSufficientStock_decrementsStockAndEvictsCache() {
        Inventory inventory = new Inventory("prod-1", 10);
        when(inventoryRepository.findById("prod-1")).thenReturn(Optional.of(inventory));

        inventoryService.reserve("prod-1", 4);

        assertThat(inventory.getAvailableQuantity()).isEqualTo(6);
        verify(inventoryRepository).save(inventory);
        verify(productCacheService).evictAfterCommit("prod-1");
    }

    @Test
    void reserveForOrder_whenSufficientStock_recordsProcessedEventDecrementsStockAndWritesReservedOutbox()
            throws Exception {
        UUID orderId = UUID.randomUUID();
        String eventId = ProcessedEvent.orderCreatedEventId(orderId);
        Inventory inventory = new Inventory("prod-1", 10);

        when(processedEventRepository.insertIfAbsent(
                eq(eventId), eq(OutboxEvent.EVENT_TYPE_ORDER_CREATED), any(Instant.class)))
                .thenReturn(1);
        when(inventoryRepository.findById("prod-1")).thenReturn(Optional.of(inventory));

        InventoryService.ReservationOutcome outcome = inventoryService.reserveForOrder(orderId, "prod-1", 3);

        assertThat(outcome).isEqualTo(InventoryService.ReservationOutcome.RESERVED);
        assertThat(inventory.getAvailableQuantity()).isEqualTo(7);

        ArgumentCaptor<Instant> processedAtCaptor = ArgumentCaptor.forClass(Instant.class);
        verify(processedEventRepository).insertIfAbsent(
                eq(eventId), eq(OutboxEvent.EVENT_TYPE_ORDER_CREATED), processedAtCaptor.capture());
        assertThat(processedAtCaptor.getValue()).isNotNull();
        verify(inventoryRepository).save(inventory);
        verify(inventoryRepository, never()).saveAndFlush(any(Inventory.class));

        ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxRepository).save(outboxCaptor.capture());
        OutboxEvent outboxEvent = outboxCaptor.getValue();
        assertThat(outboxEvent.getAggregateId()).isEqualTo(orderId.toString());
        assertThat(outboxEvent.getEventType()).isEqualTo(OutboxEvent.EVENT_TYPE_INVENTORY_RESERVED);
        assertThat(outboxEvent.getPublishedAt()).isNull();

        InventoryReservedEvent payload =
                objectMapper.readValue(outboxEvent.getPayload(), InventoryReservedEvent.class);
        assertThat(payload.orderId()).isEqualTo(orderId);
        verify(productCacheService).evictAfterCommit("prod-1");
    }

    @Test
    void reserveForOrder_whenInsufficientStock_recordsProcessedEventLeavesStockUnchangedAndWritesFailedOutbox()
            throws Exception {
        UUID orderId = UUID.randomUUID();
        String eventId = ProcessedEvent.orderCreatedEventId(orderId);
        Inventory inventory = new Inventory("prod-1", 2);

        when(processedEventRepository.insertIfAbsent(
                eq(eventId), eq(OutboxEvent.EVENT_TYPE_ORDER_CREATED), any(Instant.class)))
                .thenReturn(1);
        when(inventoryRepository.findById("prod-1")).thenReturn(Optional.of(inventory));

        InventoryService.ReservationOutcome outcome = inventoryService.reserveForOrder(orderId, "prod-1", 5);

        assertThat(outcome).isEqualTo(InventoryService.ReservationOutcome.FAILED);
        assertThat(inventory.getAvailableQuantity()).isEqualTo(2);
        verify(processedEventRepository).insertIfAbsent(
                eq(eventId), eq(OutboxEvent.EVENT_TYPE_ORDER_CREATED), any(Instant.class));
        verify(inventoryRepository, never()).save(any(Inventory.class));
        verify(inventoryRepository, never()).saveAndFlush(any(Inventory.class));

        ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxRepository).save(outboxCaptor.capture());
        OutboxEvent outboxEvent = outboxCaptor.getValue();
        assertThat(outboxEvent.getAggregateId()).isEqualTo(orderId.toString());
        assertThat(outboxEvent.getEventType()).isEqualTo(OutboxEvent.EVENT_TYPE_INVENTORY_RESERVATION_FAILED);
        assertThat(outboxEvent.getPublishedAt()).isNull();

        InventoryReservationFailedEvent payload =
                objectMapper.readValue(outboxEvent.getPayload(), InventoryReservationFailedEvent.class);
        assertThat(payload.orderId()).isEqualTo(orderId);
        assertThat(payload.reason()).contains("Insufficient stock");
        verify(productCacheService, never()).evictAfterCommit(any());
    }

    @Test
    void reserveForOrder_whenProductNotFound_recordsProcessedEventAndWritesFailedOutbox() throws Exception {
        UUID orderId = UUID.randomUUID();
        String eventId = ProcessedEvent.orderCreatedEventId(orderId);

        when(processedEventRepository.insertIfAbsent(
                eq(eventId), eq(OutboxEvent.EVENT_TYPE_ORDER_CREATED), any(Instant.class)))
                .thenReturn(1);
        when(inventoryRepository.findById("missing-prod")).thenReturn(Optional.empty());

        InventoryService.ReservationOutcome outcome = inventoryService.reserveForOrder(orderId, "missing-prod", 1);

        assertThat(outcome).isEqualTo(InventoryService.ReservationOutcome.FAILED);
        verify(processedEventRepository).insertIfAbsent(
                eq(eventId), eq(OutboxEvent.EVENT_TYPE_ORDER_CREATED), any(Instant.class));
        verify(inventoryRepository, never()).save(any(Inventory.class));
        verify(inventoryRepository, never()).saveAndFlush(any(Inventory.class));

        ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxRepository).save(outboxCaptor.capture());
        OutboxEvent outboxEvent = outboxCaptor.getValue();
        assertThat(outboxEvent.getAggregateId()).isEqualTo(orderId.toString());
        assertThat(outboxEvent.getEventType()).isEqualTo(OutboxEvent.EVENT_TYPE_INVENTORY_RESERVATION_FAILED);

        InventoryReservationFailedEvent payload =
                objectMapper.readValue(outboxEvent.getPayload(), InventoryReservationFailedEvent.class);
        assertThat(payload.orderId()).isEqualTo(orderId);
        assertThat(payload.reason()).contains("Inventory not found");
        verify(productCacheService, never()).evictAfterCommit(any());
    }

    @Test
    void reserveForOrder_whenAlreadyProcessed_returnsDuplicateAndWritesNothing() {
        UUID orderId = UUID.randomUUID();
        String eventId = ProcessedEvent.orderCreatedEventId(orderId);

        when(processedEventRepository.insertIfAbsent(
                eq(eventId), eq(OutboxEvent.EVENT_TYPE_ORDER_CREATED), any(Instant.class)))
                .thenReturn(0);

        InventoryService.ReservationOutcome outcome = inventoryService.reserveForOrder(orderId, "prod-1", 3);

        assertThat(outcome).isEqualTo(InventoryService.ReservationOutcome.DUPLICATE);
        verify(processedEventRepository).insertIfAbsent(
                eq(eventId), eq(OutboxEvent.EVENT_TYPE_ORDER_CREATED), any(Instant.class));
        verify(processedEventRepository, never()).saveAndFlush(any(ProcessedEvent.class));
        verify(inventoryRepository, never()).findById(any());
        verify(inventoryRepository, never()).save(any(Inventory.class));
        verify(inventoryRepository, never()).saveAndFlush(any(Inventory.class));
        verify(outboxRepository, never()).save(any(OutboxEvent.class));
        verify(productCacheService, never()).evictAfterCommit(any());
    }
}
