package com.nishanth.orderservice.event;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.nishanth.orderservice.dto.CreateOrderRequest;
import com.nishanth.orderservice.dto.OrderResponse;
import com.nishanth.orderservice.model.Inventory;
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
class OrderKafkaIntegrationTest {

    private static final Duration POLL_TIMEOUT = Duration.ofSeconds(10);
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
    void createOrder_publishesOrderCreatedEventAndReservesInventoryViaKafka() throws Exception {
        String productId = "prod-kafka-" + UUID.randomUUID();
        createdProductIds.add(productId);
        inventoryRepository.save(new Inventory(productId, 10));

        CreateOrderRequest request = new CreateOrderRequest("cust-kafka-1", productId, 3);
        OrderResponse response = postOrder(request, "idem-kafka-" + UUID.randomUUID());
        createdOrderIds.add(response.id());

        awaitInventoryQuantity(productId, 7, POLL_TIMEOUT);

        Inventory updated = inventoryRepository.findById(productId).orElseThrow();
        assertThat(updated.getAvailableQuantity()).isEqualTo(7);

        List<OutboxEvent> outboxEvents = outboxRepository.findByAggregateId(response.id().toString());
        assertThat(outboxEvents)
                .extracting(OutboxEvent::getEventType)
                .contains(
                        OutboxEvent.EVENT_TYPE_ORDER_CREATED,
                        OutboxEvent.EVENT_TYPE_INVENTORY_RESERVED
                );
        assertThat(outboxEvents.stream()
                .filter(e -> OutboxEvent.EVENT_TYPE_ORDER_CREATED.equals(e.getEventType()))
                .findFirst()
                .orElseThrow()
                .getPublishedAt()).isNotNull();
        assertThat(processedEventRepository.existsById(ProcessedEvent.orderCreatedEventId(response.id()))).isTrue();
    }

    @Test
    void createOrder_whenInsufficientStock_leavesStockUnchangedAndProcessesNextOrder() throws Exception {
        String productId = "prod-kafka-stock-" + UUID.randomUUID();
        createdProductIds.add(productId);
        inventoryRepository.save(new Inventory(productId, 2));

        OrderResponse rejectedOrder = postOrder(
                new CreateOrderRequest("cust-kafka-2", productId, 5),
                "idem-kafka-fail-" + UUID.randomUUID()
        );
        createdOrderIds.add(rejectedOrder.id());

        OrderResponse validOrder = postOrder(
                new CreateOrderRequest("cust-kafka-3", productId, 1),
                "idem-kafka-ok-" + UUID.randomUUID()
        );
        createdOrderIds.add(validOrder.id());

        awaitInventoryQuantity(productId, 1, POLL_TIMEOUT);

        Inventory updated = inventoryRepository.findById(productId).orElseThrow();
        assertThat(updated.getAvailableQuantity()).isEqualTo(1);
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
                    + ". Start Docker services with 'docker compose up -d' before running OrderKafkaIntegrationTest. Cause: "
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
        fail("Kafka consumer listener did not receive partition assignment within " + timeout.toSeconds()
                + " seconds from broker at " + bootstrapServers + ". Check that Kafka is reachable and healthy.");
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
}
