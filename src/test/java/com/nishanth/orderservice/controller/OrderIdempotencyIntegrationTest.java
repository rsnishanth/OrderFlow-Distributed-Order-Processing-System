package com.nishanth.orderservice.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.nishanth.orderservice.dto.CreateOrderRequest;
import com.nishanth.orderservice.dto.OrderResponse;
import com.nishanth.orderservice.event.OrderEventProducer;
import com.nishanth.orderservice.model.OutboxEvent;
import com.nishanth.orderservice.repository.OrderRepository;
import com.nishanth.orderservice.repository.OutboxRepository;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.TimeZone;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

@SpringBootTest(properties = "spring.autoconfigure.exclude=org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration")
@AutoConfigureMockMvc
class OrderIdempotencyIntegrationTest {

    static {
        TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
    }

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private OrderRepository orderRepository;

    @Autowired
    private OutboxRepository outboxRepository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @MockitoBean
    private OrderEventProducer orderEventProducer;

    @BeforeEach
    void setUp() {
        outboxRepository.deleteAll();
        orderRepository.deleteAll();
    }

    @AfterEach
    void tearDown() {
        outboxRepository.deleteAll();
        orderRepository.deleteAll();
    }

    @Test
    void createOrder_withSameKeyTwice_returns201Then200AndPersistsSingleRow() throws Exception {
        String idempotencyKey = "idem-pg-" + UUID.randomUUID();
        CreateOrderRequest request = new CreateOrderRequest("cust-100", "prod-200", 2);
        String payload = objectMapper.writeValueAsString(request);

        MvcResult firstResult = mockMvc.perform(post("/api/orders")
                        .header("Idempotency-Key", idempotencyKey)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(payload))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.customerId").value("cust-100"))
                .andExpect(jsonPath("$.productId").value("prod-200"))
                .andExpect(jsonPath("$.quantity").value(2))
                .andExpect(jsonPath("$.status").value("PENDING"))
                .andReturn();

        OrderResponse firstOrder = objectMapper.readValue(
                firstResult.getResponse().getContentAsString(),
                OrderResponse.class
        );

        MvcResult secondResult = mockMvc.perform(post("/api/orders")
                        .header("Idempotency-Key", idempotencyKey)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(payload))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value(firstOrder.id().toString()))
                .andExpect(jsonPath("$.customerId").value("cust-100"))
                .andExpect(jsonPath("$.productId").value("prod-200"))
                .andExpect(jsonPath("$.quantity").value(2))
                .andExpect(jsonPath("$.status").value("PENDING"))
                .andReturn();

        OrderResponse secondOrder = objectMapper.readValue(
                secondResult.getResponse().getContentAsString(),
                OrderResponse.class
        );

        assertThat(secondOrder.id()).isEqualTo(firstOrder.id());
        assertThat(orderRepository.count()).isEqualTo(1);
        Long totalRows = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM orders", Long.class);
        Long matchingRows = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM orders WHERE idempotency_key = ?",
                Long.class,
                idempotencyKey
        );
        assertThat(totalRows).isEqualTo(1L);
        assertThat(matchingRows).isEqualTo(1L);

        List<OutboxEvent> outboxEvents = outboxRepository.findByAggregateId(firstOrder.id().toString());
        assertThat(outboxRepository.count()).isEqualTo(1L);
        assertThat(outboxEvents).hasSize(1);
        assertThat(outboxEvents.get(0).getEventType()).isEqualTo(OutboxEvent.EVENT_TYPE_ORDER_CREATED);
        assertThat(outboxEvents.get(0).getPublishedAt()).isNull();
    }

    @Test
    void createOrder_withConcurrentSameKey_persistsSingleRowAndReturnsSameOrder() throws Exception {
        String idempotencyKey = "idem-pg-race-" + UUID.randomUUID();
        CreateOrderRequest request = new CreateOrderRequest("cust-race", "prod-race", 3);
        String payload = objectMapper.writeValueAsString(request);

        int threadCount = 5;
        CountDownLatch readyLatch = new CountDownLatch(threadCount);
        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch doneLatch = new CountDownLatch(threadCount);

        AtomicInteger createdCount = new AtomicInteger(0);
        AtomicInteger okCount = new AtomicInteger(0);
        List<UUID> returnedIds = Collections.synchronizedList(new ArrayList<>());
        List<Throwable> errors = Collections.synchronizedList(new ArrayList<>());

        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        try {
            for (int i = 0; i < threadCount; i++) {
                executor.submit(() -> {
                    readyLatch.countDown();
                    try {
                        startLatch.await();
                        MvcResult result = mockMvc.perform(post("/api/orders")
                                        .header("Idempotency-Key", idempotencyKey)
                                        .contentType(MediaType.APPLICATION_JSON)
                                        .content(payload))
                                .andReturn();
                        int statusCode = result.getResponse().getStatus();
                        if (statusCode == 201) {
                            createdCount.incrementAndGet();
                        } else if (statusCode == 200) {
                            okCount.incrementAndGet();
                        } else {
                            errors.add(new AssertionError("Unexpected status: " + statusCode));
                        }
                        OrderResponse body = objectMapper.readValue(
                                result.getResponse().getContentAsString(),
                                OrderResponse.class
                        );
                        returnedIds.add(body.id());
                    } catch (Throwable t) {
                        errors.add(t);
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

        assertThat(errors).isEmpty();
        assertThat(createdCount.get()).isEqualTo(1);
        assertThat(okCount.get()).isEqualTo(threadCount - 1);
        assertThat(returnedIds).hasSize(threadCount);
        assertThat(returnedIds).containsOnly(returnedIds.get(0));

        Long totalRows = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM orders", Long.class);
        assertThat(totalRows).isEqualTo(1L);

        List<OutboxEvent> outboxEvents = outboxRepository.findByAggregateId(returnedIds.get(0).toString());
        assertThat(outboxRepository.count()).isEqualTo(1L);
        assertThat(outboxEvents).hasSize(1);
        assertThat(outboxEvents.get(0).getPublishedAt()).isNull();
    }
}
