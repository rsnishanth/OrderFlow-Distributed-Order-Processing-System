package com.nishanth.orderservice;

import com.nishanth.orderservice.event.OrderEventProducer;
import com.nishanth.orderservice.repository.InventoryRepository;
import com.nishanth.orderservice.repository.OrderRepository;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

@SpringBootTest
class OrderServiceApplicationTests {

    @MockitoBean
    private OrderRepository orderRepository;

    @MockitoBean
    private InventoryRepository inventoryRepository;

    @MockitoBean
    private OrderEventProducer orderEventProducer;

    @Test
    void contextLoads() {
    }

}
