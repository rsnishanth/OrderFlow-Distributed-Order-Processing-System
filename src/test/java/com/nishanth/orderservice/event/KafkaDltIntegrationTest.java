package com.nishanth.orderservice.event;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.doAnswer;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.nishanth.orderservice.dto.CreateOrderRequest;
import com.nishanth.orderservice.dto.OrderResponse;
import com.nishanth.orderservice.model.Inventory;
import com.nishanth.orderservice.model.OrderStatus;
import com.nishanth.orderservice.model.ProcessedEvent;
import com.nishanth.orderservice.repository.InventoryRepository;
import com.nishanth.orderservice.repository.OrderRepository;
import com.nishanth.orderservice.repository.OutboxRepository;
import com.nishanth.orderservice.repository.ProcessedEventRepository;
import com.nishanth.orderservice.service.InventoryService;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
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
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.orm.ObjectOptimisticLockingFailureException;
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
class KafkaDltIntegrationTest {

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
    private InventoryService inventoryService;

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${app.kafka.topics.order-created}")
    private String orderCreatedTopic;

    @Value("${app.kafka.topics.order-created-dlt}")
    private String orderCreatedDltTopic;

    @Value("${app.kafka.topics.inventory-results}")
    private String inventoryResultsTopic;

    @Value("${app.kafka.topics.inventory-results-dlt}")
    private String inventoryResultsDltTopic;

    private final List<UUID> createdOrderIds = new ArrayList<>();
    private final List<String> createdProductIds = new ArrayList<>();
    private final Map<String, AtomicInteger> failuresRemainingByProductId = new ConcurrentHashMap<>();
    private final Map<String, AtomicInteger> reserveAttemptsByProductId = new ConcurrentHashMap<>();

    @BeforeEach
    void setUp() throws InterruptedException {
        createdOrderIds.clear();
        createdProductIds.clear();
        failuresRemainingByProductId.clear();
        reserveAttemptsByProductId.clear();

        assertKafkaReachable();
        awaitListenerPartitionAssignment(POLL_TIMEOUT);

        doAnswer(invocation -> {
            List<InventoryService.OrderReservationRequest> requests = invocation.getArgument(0);
            for (InventoryService.OrderReservationRequest request : requests) {
                String productId = request.productId();
                reserveAttemptsByProductId
                        .computeIfAbsent(productId, ignored -> new AtomicInteger(0))
                        .incrementAndGet();
                AtomicInteger remaining = failuresRemainingByProductId.get(productId);
                if (remaining != null && remaining.getAndDecrement() > 0) {
                    throw new ObjectOptimisticLockingFailureException("Inventory", productId);
                }
            }
            return invocation.callRealMethod();
        }).when(inventoryService).reserveForOrders(anyList());
    }

    @AfterEach
    void tearDown() {
        failuresRemainingByProductId.clear();
        reserveAttemptsByProductId.clear();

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
    void malformedPayloadOnOrdersCreated_routesDirectlyToDltAndDoesNotBlockNextOrder() throws Exception {
        String productId = "prod-dlt-malformed-order-" + UUID.randomUUID();
        createdProductIds.add(productId);
        inventoryRepository.save(new Inventory(productId, 10));

        String poisonKey = "poison-order-" + UUID.randomUUID();
        byte[] rawPoisonPayload = "{malformed-order-json".getBytes(StandardCharsets.UTF_8);

        try (KafkaConsumer<String, byte[]> dltConsumer = createDltConsumerAtEnd(orderCreatedDltTopic)) {
            sendRawBytes(orderCreatedTopic, poisonKey, rawPoisonPayload);

            ConsumerRecord<String, byte[]> dltRecord = awaitDltRecordByKey(dltConsumer, poisonKey, POLL_TIMEOUT);
            assertThat(dltRecord.topic()).isEqualTo(orderCreatedDltTopic);
            assertThat(dltRecord.value()).isEqualTo(rawPoisonPayload);
            assertThat(stringHeader(dltRecord, KafkaHeaders.DLT_ORIGINAL_TOPIC)).isEqualTo(orderCreatedTopic);
            assertThat(intHeader(dltRecord, KafkaHeaders.DLT_ORIGINAL_PARTITION)).isEqualTo(0);
            assertThat(longHeader(dltRecord, KafkaHeaders.DLT_ORIGINAL_OFFSET)).isGreaterThanOrEqualTo(0L);
            assertThat(stringHeader(dltRecord, KafkaHeaders.DLT_EXCEPTION_FQCN))
                    .contains(DeserializationException.class.getSimpleName());
            assertThat(stringHeader(dltRecord, KafkaHeaders.DLT_EXCEPTION_MESSAGE)).isNotBlank();
        }

        OrderResponse validOrder = postOrder(
                new CreateOrderRequest("cust-dlt-malformed", productId, 2),
                "idem-dlt-malformed-ok-" + UUID.randomUUID()
        );
        createdOrderIds.add(validOrder.id());

        OrderResponse confirmed = awaitOrderStatusOverHttp(validOrder.id(), OrderStatus.CONFIRMED, POLL_TIMEOUT);
        assertThat(confirmed.status()).isEqualTo(OrderStatus.CONFIRMED);
        assertThat(inventoryRepository.findById(productId).orElseThrow().getAvailableQuantity()).isEqualTo(8);
    }

    @Test
    void malformedPayloadOnInventoryResults_routesDirectlyToDltAndDoesNotBlockNextStatusUpdate() throws Exception {
        String productId = "prod-dlt-malformed-result-" + UUID.randomUUID();
        createdProductIds.add(productId);
        inventoryRepository.save(new Inventory(productId, 10));

        String poisonKey = "poison-result-" + UUID.randomUUID();
        byte[] rawPoisonPayload = "{malformed-inventory-result".getBytes(StandardCharsets.UTF_8);

        try (KafkaConsumer<String, byte[]> dltConsumer = createDltConsumerAtEnd(inventoryResultsDltTopic)) {
            sendRawBytes(inventoryResultsTopic, poisonKey, rawPoisonPayload);

            ConsumerRecord<String, byte[]> dltRecord = awaitDltRecordByKey(dltConsumer, poisonKey, POLL_TIMEOUT);
            assertThat(dltRecord.topic()).isEqualTo(inventoryResultsDltTopic);
            assertThat(dltRecord.value()).isEqualTo(rawPoisonPayload);
            assertThat(stringHeader(dltRecord, KafkaHeaders.DLT_ORIGINAL_TOPIC)).isEqualTo(inventoryResultsTopic);
            assertThat(intHeader(dltRecord, KafkaHeaders.DLT_ORIGINAL_PARTITION)).isEqualTo(0);
            assertThat(longHeader(dltRecord, KafkaHeaders.DLT_ORIGINAL_OFFSET)).isGreaterThanOrEqualTo(0L);
            assertThat(stringHeader(dltRecord, KafkaHeaders.DLT_EXCEPTION_FQCN))
                    .contains(DeserializationException.class.getSimpleName());
            assertThat(stringHeader(dltRecord, KafkaHeaders.DLT_EXCEPTION_MESSAGE)).isNotBlank();
        }

        OrderResponse validOrder = postOrder(
                new CreateOrderRequest("cust-dlt-result", productId, 3),
                "idem-dlt-result-ok-" + UUID.randomUUID()
        );
        createdOrderIds.add(validOrder.id());

        OrderResponse confirmed = awaitOrderStatusOverHttp(validOrder.id(), OrderStatus.CONFIRMED, POLL_TIMEOUT);
        assertThat(confirmed.status()).isEqualTo(OrderStatus.CONFIRMED);
        assertThat(inventoryRepository.findById(productId).orElseThrow().getAvailableQuantity()).isEqualTo(7);
    }

    @Test
    void transientFailure_isRetriedAndSucceedsWithoutPublishingToDlt() throws Exception {
        String productId = "prod-dlt-transient-" + UUID.randomUUID();
        createdProductIds.add(productId);
        inventoryRepository.save(new Inventory(productId, 10));

        // Fail twice, then succeed on attempt 3 (within the 3-retry budget)
        failuresRemainingByProductId.put(productId, new AtomicInteger(2));

        try (KafkaConsumer<String, byte[]> dltConsumer = createDltConsumerAtEnd(orderCreatedDltTopic)) {
            OrderResponse created = postOrder(
                    new CreateOrderRequest("cust-dlt-transient", productId, 3),
                    "idem-dlt-transient-" + UUID.randomUUID()
            );
            createdOrderIds.add(created.id());

            OrderResponse confirmed = awaitOrderStatusOverHttp(created.id(), OrderStatus.CONFIRMED, POLL_TIMEOUT);
            assertThat(confirmed.status()).isEqualTo(OrderStatus.CONFIRMED);
            assertThat(inventoryRepository.findById(productId).orElseThrow().getAvailableQuantity()).isEqualTo(7);
            assertThat(reserveAttemptsByProductId.get(productId).get()).isEqualTo(3);

            assertNoDltRecordForKey(dltConsumer, created.id().toString(), Duration.ofSeconds(1));
        }
    }

    @Test
    void repeatedlyFailingMessage_landsOnDltAndNextValidMessageStillProcesses() throws Exception {
        String failingProductId = "prod-dlt-repeat-fail-" + UUID.randomUUID();
        String validProductId = "prod-dlt-repeat-ok-" + UUID.randomUUID();
        createdProductIds.add(failingProductId);
        createdProductIds.add(validProductId);
        inventoryRepository.save(new Inventory(failingProductId, 10));
        inventoryRepository.save(new Inventory(validProductId, 10));

        // Exceeds 1 initial + 3 retries so the record exhausts backoff and lands on the DLT
        failuresRemainingByProductId.put(failingProductId, new AtomicInteger(10));

        try (KafkaConsumer<String, byte[]> dltConsumer = createDltConsumerAtEnd(orderCreatedDltTopic)) {
            OrderResponse failingOrder = postOrder(
                    new CreateOrderRequest("cust-dlt-fail", failingProductId, 4),
                    "idem-dlt-repeat-fail-" + UUID.randomUUID()
            );
            createdOrderIds.add(failingOrder.id());

            ConsumerRecord<String, byte[]> dltRecord =
                    awaitDltRecordByKey(dltConsumer, failingOrder.id().toString(), POLL_TIMEOUT);
            assertThat(dltRecord.topic()).isEqualTo(orderCreatedDltTopic);
            String dltPayload = new String(dltRecord.value(), StandardCharsets.UTF_8);
            assertThat(dltPayload).contains(failingOrder.id().toString(), failingProductId);
            assertThat(stringHeader(dltRecord, KafkaHeaders.DLT_ORIGINAL_TOPIC)).isEqualTo(orderCreatedTopic);
            assertThat(intHeader(dltRecord, KafkaHeaders.DLT_ORIGINAL_PARTITION)).isEqualTo(0);
            assertThat(longHeader(dltRecord, KafkaHeaders.DLT_ORIGINAL_OFFSET)).isGreaterThanOrEqualTo(0L);
            assertThat(stringHeader(dltRecord, KafkaHeaders.DLT_EXCEPTION_FQCN)).isNotBlank();
            assertThat(stringHeader(dltRecord, KafkaHeaders.DLT_EXCEPTION_MESSAGE)).isNotBlank();
            assertThat(stringHeader(dltRecord, KafkaHeaders.DLT_EXCEPTION_STACKTRACE))
                    .contains(ObjectOptimisticLockingFailureException.class.getSimpleName());

            assertThat(reserveAttemptsByProductId.get(failingProductId).get()).isEqualTo(4);

            OrderResponse validOrder = postOrder(
                    new CreateOrderRequest("cust-dlt-ok", validProductId, 2),
                    "idem-dlt-repeat-ok-" + UUID.randomUUID()
            );
            createdOrderIds.add(validOrder.id());

            OrderResponse confirmedValid = awaitOrderStatusOverHttp(
                    validOrder.id(), OrderStatus.CONFIRMED, POLL_TIMEOUT);
            assertThat(confirmedValid.status()).isEqualTo(OrderStatus.CONFIRMED);
            assertThat(inventoryRepository.findById(validProductId).orElseThrow().getAvailableQuantity()).isEqualTo(8);
            assertThat(inventoryRepository.findById(failingProductId).orElseThrow().getAvailableQuantity())
                    .isEqualTo(10);
            assertThat(getOrder(failingOrder.id()).status()).isEqualTo(OrderStatus.PENDING);
        }
    }

    private void sendRawBytes(String topic, String key, byte[] payload) throws Exception {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(props)) {
            producer.send(new ProducerRecord<>(topic, key, payload)).get(5, TimeUnit.SECONDS);
        }
    }

    private KafkaConsumer<String, byte[]> createDltConsumerAtEnd(String dltTopic) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "dlt-test-verifier-" + UUID.randomUUID());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(props);
        TopicPartition partition = new TopicPartition(dltTopic, 0);
        consumer.assign(List.of(partition));
        consumer.seekToEnd(List.of(partition));
        consumer.position(partition);
        return consumer;
    }

    private ConsumerRecord<String, byte[]> awaitDltRecordByKey(
            KafkaConsumer<String, byte[]> consumer, String expectedKey, Duration timeout) {
        long deadlineNanos = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadlineNanos) {
            ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofMillis(POLL_INTERVAL_MS));
            for (ConsumerRecord<String, byte[]> record : records) {
                if (expectedKey.equals(record.key())) {
                    return record;
                }
            }
        }
        fail("Timed out after " + timeout.toSeconds() + " seconds waiting for DLT record with key=" + expectedKey);
        return null;
    }

    private void assertNoDltRecordForKey(
            KafkaConsumer<String, byte[]> consumer, String forbiddenKey, Duration observationWindow) {
        long deadlineNanos = System.nanoTime() + observationWindow.toNanos();
        while (System.nanoTime() < deadlineNanos) {
            ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofMillis(POLL_INTERVAL_MS));
            for (ConsumerRecord<String, byte[]> record : records) {
                assertThat(record.key())
                        .as("Unexpected DLT record for key=%s", forbiddenKey)
                        .isNotEqualTo(forbiddenKey);
            }
        }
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

    private String stringHeader(ConsumerRecord<?, ?> record, String name) {
        Header header = record.headers().lastHeader(name);
        assertThat(header).as("DLT header %s", name).isNotNull();
        return new String(header.value(), StandardCharsets.UTF_8);
    }

    private int intHeader(ConsumerRecord<?, ?> record, String name) {
        Header header = record.headers().lastHeader(name);
        assertThat(header).as("DLT header %s", name).isNotNull();
        return ByteBuffer.wrap(header.value()).getInt();
    }

    private long longHeader(ConsumerRecord<?, ?> record, String name) {
        Header header = record.headers().lastHeader(name);
        assertThat(header).as("DLT header %s", name).isNotNull();
        return ByteBuffer.wrap(header.value()).getLong();
    }

    private void assertKafkaReachable() {
        Map<String, Object> config = new HashMap<>(kafkaAdmin.getConfigurationProperties());
        config.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 5000);
        config.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 5000);
        try (AdminClient adminClient = AdminClient.create(config)) {
            adminClient.describeCluster().clusterId().get(5, TimeUnit.SECONDS);
        } catch (Exception ex) {
            fail("Kafka broker is unreachable at " + bootstrapServers
                    + ". Start Docker services with 'docker compose up -d' before running KafkaDltIntegrationTest. Cause: "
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
