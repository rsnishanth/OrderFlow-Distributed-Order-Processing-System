package com.nishanth.orderservice.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.nishanth.orderservice.model.Inventory;
import com.nishanth.orderservice.model.OutboxEvent;
import com.nishanth.orderservice.model.ProcessedEvent;
import com.nishanth.orderservice.repository.InventoryRepository;
import com.nishanth.orderservice.repository.ProcessedEventRepository;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class InventoryServiceTest {

    @Mock
    private InventoryRepository inventoryRepository;

    @Mock
    private ProcessedEventRepository processedEventRepository;

    @InjectMocks
    private InventoryService inventoryService;

    @Test
    void reserveForOrder_whenNotYetProcessed_recordsProcessedEventAndDecrementsStock() {
        UUID orderId = UUID.randomUUID();
        String eventId = ProcessedEvent.orderCreatedEventId(orderId);
        Inventory inventory = new Inventory("prod-1", 10);

        when(processedEventRepository.existsById(eventId)).thenReturn(false);
        when(inventoryRepository.findById("prod-1")).thenReturn(Optional.of(inventory));

        boolean reserved = inventoryService.reserveForOrder(orderId, "prod-1", 3);

        assertThat(reserved).isTrue();
        assertThat(inventory.getAvailableQuantity()).isEqualTo(7);

        ArgumentCaptor<ProcessedEvent> processedCaptor = ArgumentCaptor.forClass(ProcessedEvent.class);
        verify(processedEventRepository).saveAndFlush(processedCaptor.capture());
        assertThat(processedCaptor.getValue().getEventId()).isEqualTo(eventId);
        assertThat(processedCaptor.getValue().getEventType()).isEqualTo(OutboxEvent.EVENT_TYPE_ORDER_CREATED);
        verify(inventoryRepository).save(inventory);
    }

    @Test
    void reserveForOrder_whenAlreadyProcessed_returnsFalseAndLeavesInventoryUntouched() {
        UUID orderId = UUID.randomUUID();
        String eventId = ProcessedEvent.orderCreatedEventId(orderId);

        when(processedEventRepository.existsById(eventId)).thenReturn(true);

        boolean reserved = inventoryService.reserveForOrder(orderId, "prod-1", 3);

        assertThat(reserved).isFalse();
        verify(processedEventRepository, never()).saveAndFlush(any(ProcessedEvent.class));
        verify(inventoryRepository, never()).findById(any());
        verify(inventoryRepository, never()).save(any(Inventory.class));
    }
}
