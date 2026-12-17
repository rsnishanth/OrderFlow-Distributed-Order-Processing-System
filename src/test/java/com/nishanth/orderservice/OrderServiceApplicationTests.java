package com.nishanth.orderservice;

import com.nishanth.orderservice.event.OrderEventProducer;
import com.nishanth.orderservice.repository.InventoryRepository;
import com.nishanth.orderservice.repository.OrderRepository;
import com.nishanth.orderservice.repository.OutboxRepository;
import com.nishanth.orderservice.repository.ProcessedEventRepository;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

@SpringBootTest
class OrderServiceApplicationTests {

    @MockitoBean
    private OrderRepository orderRepository;

    @MockitoBean
    private OutboxRepository outboxRepository;

    @MockitoBean
    private InventoryRepository inventoryRepository;

    @MockitoBean
    private ProcessedEventRepository processedEventRepository;

    @MockitoBean
    private OrderEventProducer orderEventProducer;

    @Test
    void contextLoads() {
    }

}
