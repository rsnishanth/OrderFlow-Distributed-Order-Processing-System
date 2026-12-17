package com.nishanth.orderservice.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.nishanth.orderservice.event.OrderEventProducer;
import com.nishanth.orderservice.model.Inventory;
import com.nishanth.orderservice.repository.InventoryRepository;
import java.io.IOException;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.TimeZone;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

@SpringBootTest(properties = {
        "spring.autoconfigure.exclude=org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration",
        "app.cache.enabled=true",
        "spring.data.redis.timeout=300ms",
        "spring.data.redis.connect-timeout=300ms"
})
@AutoConfigureMockMvc
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class ProductCacheRedisDownIntegrationTest {

    private static final Duration MAX_FALLBACK_LATENCY = Duration.ofSeconds(2);

    static {
        TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
    }

    @DynamicPropertySource
    static void configureUnreachableRedis(DynamicPropertyRegistry registry) {
        int unreachablePort = allocateClosedPort();
        registry.add("spring.data.redis.host", () -> "127.0.0.1");
        registry.add("spring.data.redis.port", () -> unreachablePort);
    }

    private static int allocateClosedPort() {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException ex) {
            throw new IllegalStateException("Failed to allocate an unused local port for Redis-down test", ex);
        }
    }

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private InventoryRepository inventoryRepository;

    @Autowired
    private InventoryService inventoryService;

    @MockitoBean
    private OrderEventProducer orderEventProducer;

    private final List<String> createdProductIds = new ArrayList<>();

    @BeforeEach
    void setUp() {
        createdProductIds.clear();
    }

    @AfterEach
    void tearDown() {
        for (String productId : createdProductIds) {
            if (inventoryRepository.existsById(productId)) {
                inventoryRepository.deleteById(productId);
            }
        }
    }

    @Test
    void getProduct_whenRedisIsUnreachable_fallsBackToPostgresWithinTwoSeconds() throws Exception {
        String productId = "prod-redis-down-" + UUID.randomUUID();
        createdProductIds.add(productId);
        inventoryRepository.save(new Inventory(productId, 30));

        long startNanos = System.nanoTime();
        mockMvc.perform(get("/api/products/{productId}", productId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.productId").value(productId))
                .andExpect(jsonPath("$.availableQuantity").value(30));
        Duration elapsed = Duration.ofNanos(System.nanoTime() - startNanos);

        assertThat(elapsed).isLessThan(MAX_FALLBACK_LATENCY);
    }

    @Test
    void reserve_whenRedisIsUnreachable_commitsPostgresUpdateAndSubsequentReadReturnsUpdatedStock() throws Exception {
        String productId = "prod-redis-down-write-" + UUID.randomUUID();
        createdProductIds.add(productId);
        inventoryRepository.save(new Inventory(productId, 15));

        inventoryService.reserve(productId, 4);

        long startNanos = System.nanoTime();
        mockMvc.perform(get("/api/products/{productId}", productId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.productId").value(productId))
                .andExpect(jsonPath("$.availableQuantity").value(11));
        Duration elapsed = Duration.ofNanos(System.nanoTime() - startNanos);

        assertThat(elapsed).isLessThan(MAX_FALLBACK_LATENCY);
    }
}
