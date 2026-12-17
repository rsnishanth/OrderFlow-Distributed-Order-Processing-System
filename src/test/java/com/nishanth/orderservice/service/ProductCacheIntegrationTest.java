package com.nishanth.orderservice.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.nishanth.orderservice.event.OrderEventProducer;
import com.nishanth.orderservice.model.Inventory;
import com.nishanth.orderservice.model.ProcessedEvent;
import com.nishanth.orderservice.repository.InventoryRepository;
import com.nishanth.orderservice.repository.OutboxRepository;
import com.nishanth.orderservice.repository.ProcessedEventRepository;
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
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.test.web.servlet.MockMvc;

@SpringBootTest(properties = {
        "spring.autoconfigure.exclude=org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration",
        "app.cache.enabled=true"
})
@AutoConfigureMockMvc
class ProductCacheIntegrationTest {

    static {
        TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
    }

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private InventoryService inventoryService;

    @Autowired
    private ProductCacheService productCacheService;

    @Autowired
    private OutboxRepository outboxRepository;

    @Autowired
    private ProcessedEventRepository processedEventRepository;

    @Autowired
    private StringRedisTemplate stringRedisTemplate;

    @Autowired
    private RedisConnectionFactory redisConnectionFactory;

    @MockitoSpyBean
    private InventoryRepository inventoryRepository;

    @MockitoBean
    private OrderEventProducer orderEventProducer;

    private final List<String> createdProductIds = new ArrayList<>();
    private final List<UUID> createdOrderIds = new ArrayList<>();

    @BeforeEach
    void setUp() {
        createdProductIds.clear();
        createdOrderIds.clear();
        assertRedisReachable();
    }

    @AfterEach
    void tearDown() {
        for (UUID orderId : createdOrderIds) {
            outboxRepository.deleteAll(outboxRepository.findByAggregateId(orderId.toString()));
            String processedEventId = ProcessedEvent.orderCreatedEventId(orderId);
            if (processedEventRepository.existsById(processedEventId)) {
                processedEventRepository.deleteById(processedEventId);
            }
        }
        for (String productId : createdProductIds) {
            stringRedisTemplate.delete(productCacheService.keyFor(productId));
            if (inventoryRepository.existsById(productId)) {
                inventoryRepository.deleteById(productId);
            }
        }
    }

    @Test
    void getProduct_populatesJsonCacheWithTtlAndSecondReadSkipsDatabase() throws Exception {
        String productId = "prod-cache-hit-" + UUID.randomUUID();
        createdProductIds.add(productId);
        inventoryRepository.save(new Inventory(productId, 25));
        clearInvocations(inventoryRepository);

        String cacheKey = productCacheService.keyFor(productId);
        assertThat(stringRedisTemplate.hasKey(cacheKey)).isFalse();

        // First read: cache miss -> PostgreSQL -> populates Redis
        mockMvc.perform(get("/api/products/{productId}", productId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.productId").value(productId))
                .andExpect(jsonPath("$.availableQuantity").value(25));

        verify(inventoryRepository, times(1)).findById(productId);

        String rawJson = stringRedisTemplate.opsForValue().get(cacheKey);
        assertThat(rawJson)
                .isNotNull()
                .contains("\"productId\":\"" + productId + "\"")
                .contains("\"availableQuantity\":25");

        Long ttlSeconds = stringRedisTemplate.getExpire(cacheKey);
        assertThat(ttlSeconds).isNotNull().isGreaterThan(0L).isLessThanOrEqualTo(300L);

        // Second read: cache hit -> skips PostgreSQL
        mockMvc.perform(get("/api/products/{productId}", productId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.productId").value(productId))
                .andExpect(jsonPath("$.availableQuantity").value(25));

        verify(inventoryRepository, times(1)).findById(productId);
    }

    @Test
    void reserveAndReserveForOrder_evictCachedProductSoNextReadSeesUpdatedStock() throws Exception {
        String productId = "prod-cache-evict-" + UUID.randomUUID();
        createdProductIds.add(productId);
        inventoryRepository.save(new Inventory(productId, 25));
        clearInvocations(inventoryRepository);

        String cacheKey = productCacheService.keyFor(productId);

        // Populate cache
        mockMvc.perform(get("/api/products/{productId}", productId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.availableQuantity").value(25));
        assertThat(stringRedisTemplate.hasKey(cacheKey)).isTrue();

        // Write path 1: InventoryService.reserve
        inventoryService.reserve(productId, 5);
        assertThat(stringRedisTemplate.hasKey(cacheKey)).isFalse();

        mockMvc.perform(get("/api/products/{productId}", productId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.availableQuantity").value(20));
        assertThat(stringRedisTemplate.hasKey(cacheKey)).isTrue();

        // Write path 2: InventoryService.reserveForOrder
        UUID orderId = UUID.randomUUID();
        createdOrderIds.add(orderId);
        InventoryService.ReservationOutcome outcome = inventoryService.reserveForOrder(orderId, productId, 4);
        assertThat(outcome).isEqualTo(InventoryService.ReservationOutcome.RESERVED);
        assertThat(stringRedisTemplate.hasKey(cacheKey)).isFalse();

        mockMvc.perform(get("/api/products/{productId}", productId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.availableQuantity").value(16));
    }

    @Test
    void getProduct_whenMissing_returns404AndDoesNotPopulateCache() throws Exception {
        String missingProductId = "prod-cache-missing-" + UUID.randomUUID();
        String cacheKey = productCacheService.keyFor(missingProductId);

        mockMvc.perform(get("/api/products/{productId}", missingProductId))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.status").value(404))
                .andExpect(jsonPath("$.message").value("Product not found with id: " + missingProductId));

        assertThat(stringRedisTemplate.hasKey(cacheKey)).isFalse();
    }

    private void assertRedisReachable() {
        try (RedisConnection connection = redisConnectionFactory.getConnection()) {
            String pong = connection.ping();
            assertThat(pong).isEqualToIgnoringCase("PONG");
        } catch (Exception ex) {
            fail("Redis is unreachable. Start Docker services with 'docker compose up -d' before running "
                    + "ProductCacheIntegrationTest. Cause: " + ex.getMessage(), ex);
        }
    }
}
