package com.nishanth.orderservice.event;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.nishanth.orderservice.dto.CreateOrderRequest;
import com.nishanth.orderservice.dto.OrderResponse;
import com.nishanth.orderservice.model.Inventory;
import com.nishanth.orderservice.model.Order;
import com.nishanth.orderservice.model.OrderStatus;
import com.nishanth.orderservice.model.OutboxEvent;
import com.nishanth.orderservice.model.ProcessedEvent;
import com.nishanth.orderservice.repository.InventoryRepository;
import com.nishanth.orderservice.repository.OrderRepository;
import com.nishanth.orderservice.repository.OutboxRepository;
import com.nishanth.orderservice.repository.ProcessedEventRepository;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

@SpringBootTest(properties = {
        "spring.autoconfigure.exclude=",
        "app.outbox.scheduling-enabled=true",
        "app.outbox.poll-delay-ms=250"
})
@AutoConfigureMockMvc
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class OutboxRecoveryIntegrationTest {

    private static final Duration POLL_TIMEOUT = Duration.ofSeconds(15);
    private static final long POLL_INTERVAL_MS = 200L;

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
    private InventoryRepository inventoryRepository;

    @Autowired
    private ProcessedEventRepository processedEventRepository;

    @Autowired
    private KafkaAdmin kafkaAdmin;

    @Autowired
    private KafkaListenerEndpointRegistry kafkaListenerEndpointRegistry;

    @MockitoSpyBean
    private OrderEventProducer orderEventProducer;

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    private final List<UUID> createdOrderIds = new ArrayList<>();
    private final List<String> createdProductIds = new ArrayList<>();

    private final AtomicBoolean kafkaDown = new AtomicBoolean(false);
    private final AtomicReference<String> watchedProductId = new AtomicReference<>();
    private final AtomicReference<UUID> watchedOrderId = new AtomicReference<>();
    private final AtomicInteger failedPublishAttempts = new AtomicInteger(0);
    private final AtomicInteger successfulPublishCount = new AtomicInteger(0);

    @BeforeEach
    void setUp() throws InterruptedException {
        createdOrderIds.clear();
        createdProductIds.clear();
        kafkaDown.set(false);
        watchedProductId.set(null);
        watchedOrderId.set(null);
        failedPublishAttempts.set(0);
        successfulPublishCount.set(0);

        assertKafkaReachable();
        awaitListenerPartitionAssignment(POLL_TIMEOUT);

        doAnswer(invocation -> {
            Object rawEvent = invocation.getArgument(2);
            if (rawEvent instanceof OrderCreatedEvent event) {
                String product = watchedProductId.get();
                if (kafkaDown.get() && product != null && product.equals(event.productId())) {
                    failedPublishAttempts.incrementAndGet();
                    throw new IllegalStateException("Simulated Kafka broker outage for orderId=" + event.orderId());
                }
                Object result = invocation.callRealMethod();
                UUID targetOrder = watchedOrderId.get();
                if (targetOrder != null && targetOrder.equals(event.orderId())) {
                    successfulPublishCount.incrementAndGet();
                }
                return result;
            }
            return invocation.callRealMethod();
        }).when(orderEventProducer).publish(anyString(), anyString(), any());
    }

    @AfterEach
    void tearDown() {
        kafkaDown.set(false);
        watchedProductId.set(null);
        watchedOrderId.set(null);
        for (UUID orderId : createdOrderIds) {
            outboxRepository.deleteAll(outboxRepository.findByAggregateId(orderId.toString()));
            String processedEventId = ProcessedEvent.orderCreatedEventId(orderId);
            if (processedEventRepository.existsById(processedEventId)) {
                processedEventRepository.deleteById(processedEventId);
            }
            if (orderRepository.existsById(orderId)) {
                orderRepository.deleteById(orderId);
            }
        }
        for (String productId : createdProductIds) {
            if (inventoryRepository.existsById(productId)) {
                inventoryRepository.deleteById(productId);
            }
        }
    }

    @Test
    void orderCreatedWhileKafkaIsDown_isPublishedOnRecoveryAndDeduplicatedOnRedelivery() throws Exception {
        String productId = "prod-outbox-recovery-" + UUID.randomUUID();
        createdProductIds.add(productId);
        inventoryRepository.save(new Inventory(productId, 10));

        // 1. Simulate Kafka outage during order creation
        watchedProductId.set(productId);
        kafkaDown.set(true);

        OrderResponse firstOrder = postOrder(
                new CreateOrderRequest("cust-recovery-1", productId, 3),
                "idem-outbox-recovery-" + UUID.randomUUID()
        );
        createdOrderIds.add(firstOrder.id());
        watchedOrderId.set(firstOrder.id());

        List<OutboxEvent> initialOutboxRows = outboxRepository.findByAggregateId(firstOrder.id().toString());
        assertThat(initialOutboxRows).hasSize(1);
        assertThat(initialOutboxRows.get(0).getPublishedAt()).isNull();

        // 2. Confirm scheduled OutboxPublisher retries and leaves published_at null while Kafka is down
        awaitCondition(
                () -> failedPublishAttempts.get() >= 2,
                POLL_TIMEOUT,
                () -> "Timed out after " + POLL_TIMEOUT.toSeconds()
                        + " seconds waiting for OutboxPublisher to fail at least 2 publish attempts while Kafka is down "
                        + "(observed attempts: " + failedPublishAttempts.get() + ")."
        );

        OutboxEvent stillUnpublished = outboxRepository.findByAggregateId(firstOrder.id().toString()).get(0);
        assertThat(stillUnpublished.getPublishedAt()).isNull();
        assertThat(inventoryRepository.findById(productId).orElseThrow().getAvailableQuantity()).isEqualTo(10);

        // 3. Simulate Kafka recovery and verify event is published to real Kafka and inventory is reserved
        kafkaDown.set(false);

        awaitOutboxPublished(firstOrder.id(), OutboxEvent.EVENT_TYPE_ORDER_CREATED, POLL_TIMEOUT);
        awaitInventoryQuantity(productId, 7, POLL_TIMEOUT);

        assertThat(successfulPublishCount.get()).isGreaterThanOrEqualTo(1);
        assertThat(processedEventRepository.existsById(ProcessedEvent.orderCreatedEventId(firstOrder.id()))).isTrue();

        // 4. Simulate crash between Kafka ack and published_at update (force duplicate redelivery)
        OutboxEvent publishedRow = findOutboxEvent(firstOrder.id(), OutboxEvent.EVENT_TYPE_ORDER_CREATED);
        publishedRow.setPublishedAt(null);
        outboxRepository.save(publishedRow);

        awaitCondition(
                () -> successfulPublishCount.get() >= 2,
                POLL_TIMEOUT,
                () -> "Timed out after " + POLL_TIMEOUT.toSeconds()
                        + " seconds waiting for OutboxPublisher to republish duplicate event for orderId="
                        + firstOrder.id() + " (observed successful publishes: " + successfulPublishCount.get() + ")."
        );
        awaitOutboxPublished(firstOrder.id(), OutboxEvent.EVENT_TYPE_ORDER_CREATED, POLL_TIMEOUT);

        // 5. Post a sentinel order on the single-partition topic to guarantee duplicate was consumed first
        OrderResponse sentinelOrder = postOrder(
                new CreateOrderRequest("cust-recovery-2", productId, 1),
                "idem-outbox-sentinel-" + UUID.randomUUID()
        );
        createdOrderIds.add(sentinelOrder.id());

        awaitOutboxPublished(sentinelOrder.id(), OutboxEvent.EVENT_TYPE_ORDER_CREATED, POLL_TIMEOUT);
        awaitInventoryQuantity(productId, 6, POLL_TIMEOUT);
        awaitOrderStatus(firstOrder.id(), OrderStatus.CONFIRMED, POLL_TIMEOUT);

        Inventory finalInventory = inventoryRepository.findById(productId).orElseThrow();
        assertThat(finalInventory.getAvailableQuantity()).isEqualTo(6);
        assertThat(orderRepository.findById(firstOrder.id()).orElseThrow().getStatus())
                .isEqualTo(OrderStatus.CONFIRMED);
    }

    private OrderResponse postOrder(CreateOrderRequest request, String idempotencyKey) throws Exception {
        MvcResult result = mockMvc.perform(post("/api/orders")
                        .header("Idempotency-Key", idempotencyKey)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isCreated())
                .andReturn();
        return objectMapper.readValue(result.getResponse().getContentAsString(), OrderResponse.class);
    }

    private void assertKafkaReachable() {
        Map<String, Object> config = new HashMap<>(kafkaAdmin.getConfigurationProperties());
        config.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 5000);
        config.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 5000);
        try (AdminClient adminClient = AdminClient.create(config)) {
            adminClient.describeCluster().clusterId().get(5, TimeUnit.SECONDS);
        } catch (Exception ex) {
            fail("Kafka broker is unreachable at " + bootstrapServers
                    + ". Start Docker services with 'docker compose up -d' before running OutboxRecoveryIntegrationTest. Cause: "
                    + ex.getMessage(), ex);
        }
    }

    private void awaitListenerPartitionAssignment(Duration timeout) throws InterruptedException {
        long deadlineNanos = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadlineNanos) {
            boolean allAssigned = !kafkaListenerEndpointRegistry.getListenerContainers().isEmpty();
            for (MessageListenerContainer container : kafkaListenerEndpointRegistry.getListenerContainers()) {
                if (container.getAssignedPartitions() == null || container.getAssignedPartitions().isEmpty()) {
                    allAssigned = false;
                    break;
                }
            }
            if (allAssigned) {
                return;
            }
            Thread.sleep(POLL_INTERVAL_MS);
        }
        fail("Timed out after " + timeout.toSeconds()
                + " seconds waiting for Kafka consumer listener partition assignment from broker at "
                + bootstrapServers + ".");
    }

    private OutboxEvent findOutboxEvent(UUID orderId, String eventType) {
        return outboxRepository.findByAggregateId(orderId.toString()).stream()
                .filter(event -> eventType.equals(event.getEventType()))
                .findFirst()
                .orElseThrow(() -> new AssertionError(
                        "Expected outbox event of type " + eventType + " for orderId=" + orderId));
    }

    private void awaitOutboxPublished(UUID orderId, String eventType, Duration timeout) throws InterruptedException {
        long deadlineNanos = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadlineNanos) {
            boolean published = outboxRepository.findByAggregateId(orderId.toString()).stream()
                    .filter(event -> eventType.equals(event.getEventType()))
                    .anyMatch(event -> event.getPublishedAt() != null);
            if (published) {
                return;
            }
            Thread.sleep(POLL_INTERVAL_MS);
        }
        fail("Timed out after " + timeout.toSeconds()
                + " seconds waiting for outbox_events row of type " + eventType
                + " for orderId=" + orderId + " to have published_at set.");
    }

    private void awaitOrderStatus(UUID orderId, OrderStatus expectedStatus, Duration timeout)
            throws InterruptedException {
        long deadlineNanos = System.nanoTime() + timeout.toNanos();
        OrderStatus lastStatus = null;
        while (System.nanoTime() < deadlineNanos) {
            lastStatus = orderRepository.findById(orderId)
                    .map(Order::getStatus)
                    .orElse(null);
            if (expectedStatus == lastStatus) {
                return;
            }
            Thread.sleep(POLL_INTERVAL_MS);
        }
        fail("Timed out after " + timeout.toSeconds() + " seconds waiting for orderId=" + orderId
                + " to reach status " + expectedStatus + " (last observed: " + lastStatus + ").");
    }

    private void awaitInventoryQuantity(String productId, int expectedQuantity, Duration timeout)
            throws InterruptedException {
        long deadlineNanos = System.nanoTime() + timeout.toNanos();
        Integer lastQuantity = null;
        while (System.nanoTime() < deadlineNanos) {
            lastQuantity = inventoryRepository.findById(productId)
                    .map(Inventory::getAvailableQuantity)
                    .orElse(null);
            if (Integer.valueOf(expectedQuantity).equals(lastQuantity)) {
                return;
            }
            Thread.sleep(POLL_INTERVAL_MS);
        }
        fail("Timed out after " + timeout.toSeconds() + " seconds waiting for inventory of product '" + productId
                + "' to reach " + expectedQuantity + " (last observed: " + lastQuantity
                + "). Verify Kafka at " + bootstrapServers + " is reachable and InventoryEventListener is consuming.");
    }

    private void awaitCondition(BooleanSupplier condition, Duration timeout, Supplier<String> timeoutMessage)
            throws InterruptedException {
        long deadlineNanos = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadlineNanos) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(POLL_INTERVAL_MS);
        }
        fail(timeoutMessage.get());
    }
}
