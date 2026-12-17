package com.nishanth.orderservice.event;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.nishanth.orderservice.dto.CreateOrderRequest;
import com.nishanth.orderservice.dto.OrderResponse;
import com.nishanth.orderservice.model.Inventory;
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
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

@SpringBootTest(properties = {
        "spring.autoconfigure.exclude=",
        "app.outbox.scheduling-enabled=true",
        "app.outbox.poll-delay-ms=250"
})
@AutoConfigureMockMvc
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class OrderStatusFeedbackIntegrationTest {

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

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    private final List<UUID> createdOrderIds = new ArrayList<>();
    private final List<String> createdProductIds = new ArrayList<>();

    @BeforeEach
    void setUp() throws InterruptedException {
        createdOrderIds.clear();
        createdProductIds.clear();
        assertKafkaReachable();
        awaitListenerPartitionAssignment(POLL_TIMEOUT);
    }

    @AfterEach
    void tearDown() {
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
    void createOrder_withSufficientStock_transitionsFromPendingToConfirmedOverHttp() throws Exception {
        String productId = "prod-feedback-ok-" + UUID.randomUUID();
        createdProductIds.add(productId);
        inventoryRepository.save(new Inventory(productId, 10));

        OrderResponse created = postOrder(
                new CreateOrderRequest("cust-feedback-1", productId, 3),
                "idem-feedback-ok-" + UUID.randomUUID()
        );
        createdOrderIds.add(created.id());
        assertThat(created.status()).isEqualTo(OrderStatus.PENDING);

        OrderResponse confirmed = awaitOrderStatusOverHttp(created.id(), OrderStatus.CONFIRMED, POLL_TIMEOUT);
        assertThat(confirmed.status()).isEqualTo(OrderStatus.CONFIRMED);

        Inventory updatedInventory = inventoryRepository.findById(productId).orElseThrow();
        assertThat(updatedInventory.getAvailableQuantity()).isEqualTo(7);
        assertThat(processedEventRepository.existsById(ProcessedEvent.orderCreatedEventId(created.id()))).isTrue();

        List<OutboxEvent> outboxEvents = outboxRepository.findByAggregateId(created.id().toString());
        assertThat(outboxEvents)
                .extracting(OutboxEvent::getEventType)
                .containsExactlyInAnyOrder(
                        OutboxEvent.EVENT_TYPE_ORDER_CREATED,
                        OutboxEvent.EVENT_TYPE_INVENTORY_RESERVED
                );
        assertThat(outboxEvents).allSatisfy(event -> assertThat(event.getPublishedAt()).isNotNull());
    }

    @Test
    void createOrder_withInsufficientStock_transitionsFromPendingToCancelledOverHttp() throws Exception {
        String productId = "prod-feedback-low-" + UUID.randomUUID();
        createdProductIds.add(productId);
        inventoryRepository.save(new Inventory(productId, 2));

        OrderResponse created = postOrder(
                new CreateOrderRequest("cust-feedback-2", productId, 5),
                "idem-feedback-low-" + UUID.randomUUID()
        );
        createdOrderIds.add(created.id());
        assertThat(created.status()).isEqualTo(OrderStatus.PENDING);

        OrderResponse cancelled = awaitOrderStatusOverHttp(created.id(), OrderStatus.CANCELLED, POLL_TIMEOUT);
        assertThat(cancelled.status()).isEqualTo(OrderStatus.CANCELLED);

        Inventory unchangedInventory = inventoryRepository.findById(productId).orElseThrow();
        assertThat(unchangedInventory.getAvailableQuantity()).isEqualTo(2);
        assertThat(processedEventRepository.existsById(ProcessedEvent.orderCreatedEventId(created.id()))).isTrue();

        List<OutboxEvent> outboxEvents = outboxRepository.findByAggregateId(created.id().toString());
        assertThat(outboxEvents)
                .extracting(OutboxEvent::getEventType)
                .containsExactlyInAnyOrder(
                        OutboxEvent.EVENT_TYPE_ORDER_CREATED,
                        OutboxEvent.EVENT_TYPE_INVENTORY_RESERVATION_FAILED
                );
        assertThat(outboxEvents).allSatisfy(event -> assertThat(event.getPublishedAt()).isNotNull());
    }

    @Test
    void createOrder_whenProductDoesNotExist_transitionsFromPendingToCancelledOverHttp() throws Exception {
        String missingProductId = "prod-feedback-missing-" + UUID.randomUUID();

        OrderResponse created = postOrder(
                new CreateOrderRequest("cust-feedback-3", missingProductId, 1),
                "idem-feedback-missing-" + UUID.randomUUID()
        );
        createdOrderIds.add(created.id());
        assertThat(created.status()).isEqualTo(OrderStatus.PENDING);

        OrderResponse cancelled = awaitOrderStatusOverHttp(created.id(), OrderStatus.CANCELLED, POLL_TIMEOUT);
        assertThat(cancelled.status()).isEqualTo(OrderStatus.CANCELLED);
        assertThat(processedEventRepository.existsById(ProcessedEvent.orderCreatedEventId(created.id()))).isTrue();

        List<OutboxEvent> outboxEvents = outboxRepository.findByAggregateId(created.id().toString());
        assertThat(outboxEvents)
                .extracting(OutboxEvent::getEventType)
                .containsExactlyInAnyOrder(
                        OutboxEvent.EVENT_TYPE_ORDER_CREATED,
                        OutboxEvent.EVENT_TYPE_INVENTORY_RESERVATION_FAILED
                );
        assertThat(outboxEvents).allSatisfy(event -> assertThat(event.getPublishedAt()).isNotNull());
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

    private OrderResponse getOrder(UUID orderId) throws Exception {
        MvcResult result = mockMvc.perform(get("/api/orders/{id}", orderId))
                .andExpect(status().isOk())
                .andReturn();
        return objectMapper.readValue(result.getResponse().getContentAsString(), OrderResponse.class);
    }

    private OrderResponse awaitOrderStatusOverHttp(UUID orderId, OrderStatus expectedStatus, Duration timeout)
            throws Exception {
        long deadlineNanos = System.nanoTime() + timeout.toNanos();
        OrderStatus lastStatus = null;
        while (System.nanoTime() < deadlineNanos) {
            OrderResponse response = getOrder(orderId);
            lastStatus = response.status();
            if (expectedStatus == lastStatus) {
                return response;
            }
            Thread.sleep(POLL_INTERVAL_MS);
        }
        fail("Timed out after " + timeout.toSeconds() + " seconds waiting for orderId=" + orderId
                + " to reach status " + expectedStatus + " via GET /api/orders/{id} (last observed: "
                + lastStatus + ").");
        return null;
    }

    private void assertKafkaReachable() {
        Map<String, Object> config = new HashMap<>(kafkaAdmin.getConfigurationProperties());
        config.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 5000);
        config.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 5000);
        try (AdminClient adminClient = AdminClient.create(config)) {
            adminClient.describeCluster().clusterId().get(5, TimeUnit.SECONDS);
        } catch (Exception ex) {
            fail("Kafka broker is unreachable at " + bootstrapServers
                    + ". Start Docker services with 'docker compose up -d' before running OrderStatusFeedbackIntegrationTest. Cause: "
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
                + " seconds waiting for Kafka consumer listeners to receive partition assignments from broker at "
                + bootstrapServers + ".");
    }
}
