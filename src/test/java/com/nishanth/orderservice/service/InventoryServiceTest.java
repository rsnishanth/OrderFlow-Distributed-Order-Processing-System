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
import com.nishanth.orderservice.service.InventoryService.OrderReservationRequest;
import com.nishanth.orderservice.service.InventoryService.ReservationOutcome;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.Set;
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

    @Test
    @SuppressWarnings("unchecked")
    void reserveForOrders_whenMultipleOrdersShareAndSpanProducts_loadsOnceAppliesInOrderAndEvictsDistinctProducts() {
        UUID orderId1 = UUID.randomUUID();
        UUID orderId2 = UUID.randomUUID();
        UUID orderId3 = UUID.randomUUID();
        Inventory prod1 = new Inventory("prod-1", 10);
        Inventory prod2 = new Inventory("prod-2", 8);

        when(processedEventRepository.findExistingEventIds(any(Collection.class))).thenReturn(Set.of());
        when(inventoryRepository.findAllById(any(Iterable.class))).thenReturn(List.of(prod1, prod2));

        List<ReservationOutcome> outcomes = inventoryService.reserveForOrders(List.of(
                new OrderReservationRequest(orderId1, "prod-1", 3),
                new OrderReservationRequest(orderId2, "prod-2", 4),
                new OrderReservationRequest(orderId3, "prod-1", 2)
        ));

        assertThat(outcomes).containsExactly(
                ReservationOutcome.RESERVED,
                ReservationOutcome.RESERVED,
                ReservationOutcome.RESERVED
        );
        assertThat(prod1.getAvailableQuantity()).isEqualTo(5);
        assertThat(prod2.getAvailableQuantity()).isEqualTo(4);

        ArgumentCaptor<Collection<String>> existingIdsCaptor = ArgumentCaptor.forClass(Collection.class);
        verify(processedEventRepository).findExistingEventIds(existingIdsCaptor.capture());
        assertThat(existingIdsCaptor.getValue()).containsExactly(
                ProcessedEvent.orderCreatedEventId(orderId1),
                ProcessedEvent.orderCreatedEventId(orderId2),
                ProcessedEvent.orderCreatedEventId(orderId3)
        );

        ArgumentCaptor<Iterable<String>> productIdsCaptor = ArgumentCaptor.forClass(Iterable.class);
        verify(inventoryRepository).findAllById(productIdsCaptor.capture());
        assertThat(productIdsCaptor.getValue()).containsExactly("prod-1", "prod-2");

        ArgumentCaptor<Iterable<ProcessedEvent>> processedCaptor = ArgumentCaptor.forClass(Iterable.class);
        verify(processedEventRepository).saveAll(processedCaptor.capture());
        List<ProcessedEvent> savedProcessed = new ArrayList<>();
        processedCaptor.getValue().forEach(savedProcessed::add);
        assertThat(savedProcessed).hasSize(3);
        assertThat(savedProcessed).allSatisfy(event -> assertThat(event.isNew()).isTrue());

        ArgumentCaptor<Iterable<Inventory>> inventoryCaptor = ArgumentCaptor.forClass(Iterable.class);
        verify(inventoryRepository).saveAll(inventoryCaptor.capture());
        assertThat(inventoryCaptor.getValue()).containsExactly(prod1, prod2);

        ArgumentCaptor<Iterable<OutboxEvent>> outboxCaptor = ArgumentCaptor.forClass(Iterable.class);
        verify(outboxRepository).saveAll(outboxCaptor.capture());
        assertThat(outboxCaptor.getValue())
                .extracting(OutboxEvent::getAggregateId, OutboxEvent::getEventType)
                .containsExactly(
                        org.assertj.core.groups.Tuple.tuple(orderId1.toString(), OutboxEvent.EVENT_TYPE_INVENTORY_RESERVED),
                        org.assertj.core.groups.Tuple.tuple(orderId2.toString(), OutboxEvent.EVENT_TYPE_INVENTORY_RESERVED),
                        org.assertj.core.groups.Tuple.tuple(orderId3.toString(), OutboxEvent.EVENT_TYPE_INVENTORY_RESERVED)
                );

        verify(productCacheService).evictAfterCommit("prod-1");
        verify(productCacheService).evictAfterCommit("prod-2");
    }

    @Test
    @SuppressWarnings("unchecked")
    void reserveForOrders_whenIntraBatchDuplicateOrderId_processesFirstAndSkipsDuplicate() {
        UUID orderId = UUID.randomUUID();
        Inventory prod1 = new Inventory("prod-1", 10);

        when(processedEventRepository.findExistingEventIds(any(Collection.class))).thenReturn(Set.of());
        when(inventoryRepository.findAllById(any(Iterable.class))).thenReturn(List.of(prod1));

        List<ReservationOutcome> outcomes = inventoryService.reserveForOrders(List.of(
                new OrderReservationRequest(orderId, "prod-1", 3),
                new OrderReservationRequest(orderId, "prod-1", 3)
        ));

        assertThat(outcomes).containsExactly(ReservationOutcome.RESERVED, ReservationOutcome.DUPLICATE);
        assertThat(prod1.getAvailableQuantity()).isEqualTo(7);

        ArgumentCaptor<Collection<String>> existingIdsCaptor = ArgumentCaptor.forClass(Collection.class);
        verify(processedEventRepository).findExistingEventIds(existingIdsCaptor.capture());
        assertThat(existingIdsCaptor.getValue()).containsExactly(ProcessedEvent.orderCreatedEventId(orderId));

        ArgumentCaptor<Iterable<ProcessedEvent>> processedCaptor = ArgumentCaptor.forClass(Iterable.class);
        verify(processedEventRepository).saveAll(processedCaptor.capture());
        assertThat(processedCaptor.getValue()).hasSize(1);

        ArgumentCaptor<Iterable<OutboxEvent>> outboxCaptor = ArgumentCaptor.forClass(Iterable.class);
        verify(outboxRepository).saveAll(outboxCaptor.capture());
        assertThat(outboxCaptor.getValue()).hasSize(1);

        verify(productCacheService).evictAfterCommit("prod-1");
    }

    @Test
    @SuppressWarnings("unchecked")
    void reserveForOrders_whenCrossBatchDuplicateMixedWithInsufficientAndValid_appliesInPartitionOrder() {
        UUID duplicateOrderId = UUID.randomUUID();
        UUID tooLargeOrderId = UUID.randomUUID();
        UUID validOrderId = UUID.randomUUID();
        UUID insufficientAfterValidOrderId = UUID.randomUUID();
        Inventory prod1 = new Inventory("prod-1", 5);

        when(processedEventRepository.findExistingEventIds(any(Collection.class)))
                .thenReturn(Set.of(ProcessedEvent.orderCreatedEventId(duplicateOrderId)));
        when(inventoryRepository.findAllById(any(Iterable.class))).thenReturn(List.of(prod1));

        List<ReservationOutcome> outcomes = inventoryService.reserveForOrders(List.of(
                new OrderReservationRequest(duplicateOrderId, "prod-1", 2),
                new OrderReservationRequest(tooLargeOrderId, "prod-1", 6),
                new OrderReservationRequest(validOrderId, "prod-1", 4),
                new OrderReservationRequest(insufficientAfterValidOrderId, "prod-1", 2)
        ));

        assertThat(outcomes).containsExactly(
                ReservationOutcome.DUPLICATE,
                ReservationOutcome.FAILED,
                ReservationOutcome.RESERVED,
                ReservationOutcome.FAILED
        );
        assertThat(prod1.getAvailableQuantity()).isEqualTo(1);

        ArgumentCaptor<Iterable<OutboxEvent>> outboxCaptor = ArgumentCaptor.forClass(Iterable.class);
        verify(outboxRepository).saveAll(outboxCaptor.capture());
        assertThat(outboxCaptor.getValue())
                .extracting(OutboxEvent::getAggregateId, OutboxEvent::getEventType)
                .containsExactly(
                        org.assertj.core.groups.Tuple.tuple(
                                tooLargeOrderId.toString(), OutboxEvent.EVENT_TYPE_INVENTORY_RESERVATION_FAILED),
                        org.assertj.core.groups.Tuple.tuple(
                                validOrderId.toString(), OutboxEvent.EVENT_TYPE_INVENTORY_RESERVED),
                        org.assertj.core.groups.Tuple.tuple(
                                insufficientAfterValidOrderId.toString(),
                                OutboxEvent.EVENT_TYPE_INVENTORY_RESERVATION_FAILED)
                );

        verify(productCacheService).evictAfterCommit("prod-1");
    }

    @Test
    @SuppressWarnings("unchecked")
    void reserveForOrders_whenAllOrdersAlreadyProcessed_skipsInventoryLookupAndWrites() {
        UUID orderId1 = UUID.randomUUID();
        UUID orderId2 = UUID.randomUUID();

        when(processedEventRepository.findExistingEventIds(any(Collection.class))).thenReturn(Set.of(
                ProcessedEvent.orderCreatedEventId(orderId1),
                ProcessedEvent.orderCreatedEventId(orderId2)
        ));

        List<ReservationOutcome> outcomes = inventoryService.reserveForOrders(List.of(
                new OrderReservationRequest(orderId1, "prod-1", 2),
                new OrderReservationRequest(orderId2, "prod-2", 1)
        ));

        assertThat(outcomes).containsExactly(ReservationOutcome.DUPLICATE, ReservationOutcome.DUPLICATE);
        verify(inventoryRepository, never()).findAllById(any());
        verify(inventoryRepository, never()).saveAll(any());
        verify(processedEventRepository, never()).saveAll(any());
        verify(outboxRepository, never()).saveAll(any());
        verify(productCacheService, never()).evictAfterCommit(any());
    }

    @Test
    @SuppressWarnings("unchecked")
    void reserveForOrders_whenProductMissingOrNonPositiveQuantity_writesFailedOutboxWithoutEvictingCache() {
        UUID missingProductOrderId = UUID.randomUUID();
        UUID zeroQuantityOrderId = UUID.randomUUID();

        when(processedEventRepository.findExistingEventIds(any(Collection.class))).thenReturn(Set.of());
        when(inventoryRepository.findAllById(any(Iterable.class))).thenReturn(List.of());

        List<ReservationOutcome> outcomes = inventoryService.reserveForOrders(List.of(
                new OrderReservationRequest(missingProductOrderId, "missing-prod", 2),
                new OrderReservationRequest(zeroQuantityOrderId, "prod-1", 0)
        ));

        assertThat(outcomes).containsExactly(ReservationOutcome.FAILED, ReservationOutcome.FAILED);
        verify(inventoryRepository, never()).saveAll(any());
        verify(productCacheService, never()).evictAfterCommit(any());

        ArgumentCaptor<Iterable<ProcessedEvent>> processedCaptor = ArgumentCaptor.forClass(Iterable.class);
        verify(processedEventRepository).saveAll(processedCaptor.capture());
        assertThat(processedCaptor.getValue()).hasSize(2);

        ArgumentCaptor<Iterable<OutboxEvent>> outboxCaptor = ArgumentCaptor.forClass(Iterable.class);
        verify(outboxRepository).saveAll(outboxCaptor.capture());
        assertThat(outboxCaptor.getValue())
                .extracting(OutboxEvent::getAggregateId, OutboxEvent::getEventType)
                .containsExactly(
                        org.assertj.core.groups.Tuple.tuple(
                                missingProductOrderId.toString(), OutboxEvent.EVENT_TYPE_INVENTORY_RESERVATION_FAILED),
                        org.assertj.core.groups.Tuple.tuple(
                                zeroQuantityOrderId.toString(), OutboxEvent.EVENT_TYPE_INVENTORY_RESERVATION_FAILED)
                );
    }
}
