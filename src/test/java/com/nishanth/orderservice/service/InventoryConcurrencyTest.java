package com.nishanth.orderservice.service;

import static org.assertj.core.api.Assertions.assertThat;

import com.nishanth.orderservice.event.OrderEventProducer;
import com.nishanth.orderservice.model.Inventory;
import com.nishanth.orderservice.repository.InventoryRepository;
import java.util.TimeZone;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

@SpringBootTest(properties = "spring.autoconfigure.exclude=org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration")
class InventoryConcurrencyTest {

    private static final String PRODUCT_ID = "p-last";

    static {
        TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
    }

    @Autowired
    private InventoryService inventoryService;

    @Autowired
    private InventoryRepository inventoryRepository;

    @MockitoBean
    private OrderEventProducer orderEventProducer;

    @BeforeEach
    void setUp() {
        if (inventoryRepository.existsById(PRODUCT_ID)) {
            inventoryRepository.deleteById(PRODUCT_ID);
        }
        inventoryRepository.save(new Inventory(PRODUCT_ID, 1));
    }

    @AfterEach
    void tearDown() {
        if (inventoryRepository.existsById(PRODUCT_ID)) {
            inventoryRepository.deleteById(PRODUCT_ID);
        }
    }

    @Test
    void concurrentReserve_onlyOneSucceedsAndStockBecomesZero() throws InterruptedException {
        int threadCount = 10;
        CountDownLatch readyLatch = new CountDownLatch(threadCount);
        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch doneLatch = new CountDownLatch(threadCount);

        AtomicInteger successes = new AtomicInteger(0);
        AtomicInteger failures = new AtomicInteger(0);

        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        try {
            for (int i = 0; i < threadCount; i++) {
                executor.submit(() -> {
                    readyLatch.countDown();
                    try {
                        startLatch.await();
                        inventoryService.reserve(PRODUCT_ID, 1);
                        successes.incrementAndGet();
                    } catch (Exception ex) {
                        failures.incrementAndGet();
                    } finally {
                        doneLatch.countDown();
                    }
                });
            }

            assertThat(readyLatch.await(10, TimeUnit.SECONDS)).isTrue();
            startLatch.countDown();
            assertThat(doneLatch.await(30, TimeUnit.SECONDS)).isTrue();
        } finally {
            executor.shutdownNow();
        }

        assertThat(successes.get()).isEqualTo(1);
        assertThat(failures.get()).isEqualTo(9);

        Inventory remaining = inventoryRepository.findById(PRODUCT_ID).orElseThrow();
        assertThat(remaining.getAvailableQuantity()).isEqualTo(0);
    }
}
