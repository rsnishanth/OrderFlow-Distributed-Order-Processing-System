package com.nishanth.orderservice.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.nishanth.orderservice.event.InventoryReservedEvent;
import com.nishanth.orderservice.event.OrderCreatedEvent;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.dao.TransientDataAccessResourceException;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.ListenerExecutionFailedException;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.messaging.converter.MessageConversionException;
import org.springframework.orm.ObjectOptimisticLockingFailureException;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.util.backoff.FixedBackOff;

class KafkaConfigTest {

    private static final String ORDER_CREATED_TOPIC = "orders.created";
    private static final String ORDER_CREATED_DLT = "orders.created.DLT";
    private static final String INVENTORY_RESULTS_TOPIC = "inventory.results";
    private static final String INVENTORY_RESULTS_DLT = "inventory.results.DLT";

    private final KafkaConfig kafkaConfig = new KafkaConfig();
    private final KafkaErrorHandlingConfiguration errorHandlingConfig = new KafkaErrorHandlingConfiguration();

    @Test
    void topicBeans_defineMainAndDltTopicsWithSinglePartitionAndReplica() {
        NewTopic orderCreated = kafkaConfig.orderCreatedTopic(ORDER_CREATED_TOPIC);
        NewTopic orderCreatedDlt = kafkaConfig.orderCreatedDltTopic(ORDER_CREATED_DLT);
        NewTopic inventoryResults = kafkaConfig.inventoryResultsTopic(INVENTORY_RESULTS_TOPIC);
        NewTopic inventoryResultsDlt = kafkaConfig.inventoryResultsDltTopic(INVENTORY_RESULTS_DLT);

        assertTopic(orderCreated, ORDER_CREATED_TOPIC);
        assertTopic(orderCreatedDlt, ORDER_CREATED_DLT);
        assertTopic(inventoryResults, INVENTORY_RESULTS_TOPIC);
        assertTopic(inventoryResultsDlt, INVENTORY_RESULTS_DLT);
    }

    @Test
    @SuppressWarnings("unchecked")
    void deadLetterPublishingRecoverer_routesDeserializedEventsViaJsonTemplateWithDiagnosticHeaders() {
        KafkaOperations<Object, Object> byteArrayTemplate = mock(KafkaOperations.class);
        KafkaOperations<Object, Object> jsonTemplate = mock(KafkaOperations.class);
        when(jsonTemplate.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));

        Consumer<?, ?> consumer = mock(Consumer.class);
        when(consumer.partitionsFor(eq(ORDER_CREATED_DLT), any()))
                .thenReturn(List.of(new PartitionInfo(ORDER_CREATED_DLT, 0, null, null, null)));
        when(consumer.partitionsFor(eq(INVENTORY_RESULTS_DLT), any()))
                .thenReturn(List.of(new PartitionInfo(INVENTORY_RESULTS_DLT, 0, null, null, null)));

        DeadLetterPublishingRecoverer recoverer = errorHandlingConfig.buildDeadLetterPublishingRecoverer(
                byteArrayTemplate,
                jsonTemplate,
                ORDER_CREATED_TOPIC,
                ORDER_CREATED_DLT,
                INVENTORY_RESULTS_TOPIC,
                INVENTORY_RESULTS_DLT
        );

        UUID orderId = UUID.randomUUID();
        OrderCreatedEvent orderEvent = new OrderCreatedEvent(orderId, "prod-1", 2, "idem-1");
        ConsumerRecord<Object, Object> orderRecord = new ConsumerRecord<>(
                ORDER_CREATED_TOPIC, 0, 42L, orderId.toString(), orderEvent);

        recoverer.accept(orderRecord, consumer, new RuntimeException("db timeout"));

        ArgumentCaptor<ProducerRecord<Object, Object>> captor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(jsonTemplate).send(captor.capture());
        verify(byteArrayTemplate, never()).send(any(ProducerRecord.class));

        ProducerRecord<Object, Object> sent = captor.getValue();
        assertThat(sent.topic()).isEqualTo(ORDER_CREATED_DLT);
        assertThat(sent.partition()).isEqualTo(0);
        assertThat(sent.key()).isEqualTo(orderId.toString());
        assertThat(sent.value()).isEqualTo(orderEvent);
        assertThat(stringHeader(sent, KafkaHeaders.DLT_ORIGINAL_TOPIC)).isEqualTo(ORDER_CREATED_TOPIC);
        assertThat(intHeader(sent, KafkaHeaders.DLT_ORIGINAL_PARTITION)).isEqualTo(0);
        assertThat(longHeader(sent, KafkaHeaders.DLT_ORIGINAL_OFFSET)).isEqualTo(42L);
        assertThat(stringHeader(sent, KafkaHeaders.DLT_EXCEPTION_FQCN)).isEqualTo(RuntimeException.class.getName());
        assertThat(stringHeader(sent, KafkaHeaders.DLT_EXCEPTION_MESSAGE)).isEqualTo("db timeout");

        InventoryReservedEvent statusEvent = new InventoryReservedEvent(orderId);
        ConsumerRecord<Object, Object> statusRecord = new ConsumerRecord<>(
                INVENTORY_RESULTS_TOPIC, 0, 7L, orderId.toString(), statusEvent);

        recoverer.accept(statusRecord, consumer, new IllegalArgumentException("bad status"));

        ArgumentCaptor<ProducerRecord<Object, Object>> statusCaptor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(jsonTemplate, org.mockito.Mockito.times(2)).send(statusCaptor.capture());
        ProducerRecord<Object, Object> sentStatus = statusCaptor.getAllValues().get(1);
        assertThat(sentStatus.topic()).isEqualTo(INVENTORY_RESULTS_DLT);
        assertThat(sentStatus.partition()).isEqualTo(0);
        assertThat(stringHeader(sentStatus, KafkaHeaders.DLT_ORIGINAL_TOPIC)).isEqualTo(INVENTORY_RESULTS_TOPIC);
    }

    @Test
    @SuppressWarnings("unchecked")
    void deadLetterPublishingRecoverer_routesMalformedBytesViaByteArrayTemplate() {
        KafkaOperations<Object, Object> byteArrayTemplate = mock(KafkaOperations.class);
        KafkaOperations<Object, Object> jsonTemplate = mock(KafkaOperations.class);
        when(byteArrayTemplate.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));

        Consumer<?, ?> consumer = mock(Consumer.class);
        when(consumer.partitionsFor(eq(ORDER_CREATED_DLT), any()))
                .thenReturn(List.of(new PartitionInfo(ORDER_CREATED_DLT, 0, null, null, null)));

        DeadLetterPublishingRecoverer recoverer = errorHandlingConfig.buildDeadLetterPublishingRecoverer(
                byteArrayTemplate,
                jsonTemplate,
                ORDER_CREATED_TOPIC,
                ORDER_CREATED_DLT,
                INVENTORY_RESULTS_TOPIC,
                INVENTORY_RESULTS_DLT
        );

        byte[] rawPoisonBytes = "{malformed-json".getBytes(StandardCharsets.UTF_8);
        RecordHeaders headers = new RecordHeaders();
        try (ErrorHandlingDeserializer<OrderCreatedEvent> deserializer =
                     new ErrorHandlingDeserializer<>(new JsonDeserializer<>(OrderCreatedEvent.class))) {
            OrderCreatedEvent result = deserializer.deserialize(ORDER_CREATED_TOPIC, headers, rawPoisonBytes);
            assertThat(result).isNull();
        }

        ConsumerRecord<Object, Object> malformedRecord = new ConsumerRecord<>(
                ORDER_CREATED_TOPIC,
                0,
                9L,
                System.currentTimeMillis(),
                TimestampType.CREATE_TIME,
                ConsumerRecord.NULL_SIZE,
                rawPoisonBytes.length,
                "poison-key",
                null,
                headers,
                java.util.Optional.empty()
        );

        DeserializationException deserializationException = new DeserializationException(
                "failed to deserialize JSON", rawPoisonBytes, false, new RuntimeException("parse error"));

        recoverer.accept(malformedRecord, consumer, deserializationException);

        ArgumentCaptor<ProducerRecord<Object, Object>> captor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(byteArrayTemplate).send(captor.capture());
        verify(jsonTemplate, never()).send(any(ProducerRecord.class));

        ProducerRecord<Object, Object> sent = captor.getValue();
        assertThat(sent.topic()).isEqualTo(ORDER_CREATED_DLT);
        assertThat(sent.partition()).isEqualTo(0);
        assertThat(sent.key()).isEqualTo("poison-key");
        assertThat(sent.value()).isEqualTo(rawPoisonBytes);
        assertThat(stringHeader(sent, KafkaHeaders.DLT_ORIGINAL_TOPIC)).isEqualTo(ORDER_CREATED_TOPIC);
        assertThat(longHeader(sent, KafkaHeaders.DLT_ORIGINAL_OFFSET)).isEqualTo(9L);
        assertThat(stringHeader(sent, KafkaHeaders.DLT_EXCEPTION_FQCN))
                .contains(DeserializationException.class.getSimpleName());
    }

    @Test
    void kafkaErrorHandler_configuresBoundedFixedBackOffWith500MsAnd3Retries() {
        DeadLetterPublishingRecoverer recoverer = mock(DeadLetterPublishingRecoverer.class);

        DefaultErrorHandler errorHandler = (DefaultErrorHandler) errorHandlingConfig.kafkaErrorHandler(
                recoverer, 500L, 3L);

        Object failureTracker = ReflectionTestUtils.getField(errorHandler, "failureTracker");
        assertThat(failureTracker).isNotNull();
        Object backOff = ReflectionTestUtils.getField(failureTracker, "backOff");
        assertThat(backOff).isInstanceOf(FixedBackOff.class);

        FixedBackOff fixedBackOff = (FixedBackOff) backOff;
        assertThat(fixedBackOff.getInterval()).isEqualTo(500L);
        assertThat(fixedBackOff.getMaxAttempts()).isEqualTo(3L);
    }

    @Test
    void kafkaErrorHandler_sendsNonRetryableExceptionsStraightToRecovererWithoutRetries() {
        List<Exception> nonRetryableExceptions = List.of(
                new DeserializationException("bad json", "{".getBytes(StandardCharsets.UTF_8), false, null),
                new SerializationException("corrupt payload"),
                new ListenerExecutionFailedException("listener failed", new IllegalArgumentException("missing orderId")),
                new MessageConversionException("cannot convert")
        );

        for (Exception ex : nonRetryableExceptions) {
            DeadLetterPublishingRecoverer recoverer = mock(DeadLetterPublishingRecoverer.class);
            DefaultErrorHandler errorHandler = (DefaultErrorHandler) errorHandlingConfig.kafkaErrorHandler(
                    recoverer, 1L, 3L);
            Consumer<?, ?> consumer = mock(Consumer.class);
            MessageListenerContainer container = mockContainer();
            ConsumerRecord<Object, Object> record = new ConsumerRecord<>(ORDER_CREATED_TOPIC, 0, 1L, "k", "v");

            errorHandler.handleRemaining(ex, List.of(record), consumer, container);

            verify(recoverer).accept(record, consumer, ex);
        }
    }

    @Test
    void kafkaErrorHandler_retriesTransientExceptionsUpToMaxAttemptsBeforeRecoverer() {
        List<Exception> retryableExceptions = List.of(
                new ListenerExecutionFailedException(
                        "optimistic lock", new ObjectOptimisticLockingFailureException("Inventory", "prod-1")),
                new ListenerExecutionFailedException(
                        "db blip", new TransientDataAccessResourceException("temporary outage")),
                new ListenerExecutionFailedException("unexpected", new RuntimeException("transient failure"))
        );

        for (Exception ex : retryableExceptions) {
            DeadLetterPublishingRecoverer recoverer = mock(DeadLetterPublishingRecoverer.class);
            DefaultErrorHandler errorHandler = (DefaultErrorHandler) errorHandlingConfig.kafkaErrorHandler(
                    recoverer, 1L, 3L);
            Consumer<?, ?> consumer = mock(Consumer.class);
            MessageListenerContainer container = mockContainer();
            ConsumerRecord<Object, Object> record = new ConsumerRecord<>(ORDER_CREATED_TOPIC, 0, 5L, "k", "v");

            // Initial attempt + 3 retries: attempts 1..3 re-seek and throw RecordInRetryException without recovering
            for (int attempt = 1; attempt <= 3; attempt++) {
                assertThatThrownBy(() -> errorHandler.handleRemaining(ex, List.of(record), consumer, container))
                        .isInstanceOf(RuntimeException.class)
                        .hasMessageContaining("Record in retry")
                        .satisfies(thrown -> assertThat(thrown.getClass().getSimpleName())
                                .isEqualTo("RecordInRetryException"));
                verifyNoInteractions(recoverer);
            }

            // Attempt 4 exhausts retries and invokes the DLT recoverer
            errorHandler.handleRemaining(ex, List.of(record), consumer, container);
            verify(recoverer).accept(record, consumer, ex);
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void conditionalOnBeanGuards_skipKafkaErrorHandlingWhenKafkaBeansAbsentAndActivateWhenPresent() {
        ApplicationContextRunner contextRunner = new ApplicationContextRunner()
                .withUserConfiguration(KafkaConfig.class)
                .withPropertyValues(
                        "app.kafka.topics.order-created=orders.created",
                        "app.kafka.topics.order-created-dlt=orders.created.DLT",
                        "app.kafka.topics.inventory-results=inventory.results",
                        "app.kafka.topics.inventory-results-dlt=inventory.results.DLT",
                        "app.kafka.retry.backoff-ms=500",
                        "app.kafka.retry.max-attempts=3"
                );

        contextRunner.run(context -> {
            assertThat(context).hasBean("orderCreatedTopic");
            assertThat(context).hasBean("orderCreatedDltTopic");
            assertThat(context).hasBean("inventoryResultsTopic");
            assertThat(context).hasBean("inventoryResultsDltTopic");
            assertThat(context).doesNotHaveBean(DeadLetterPublishingRecoverer.class);
            assertThat(context).doesNotHaveBean(CommonErrorHandler.class);
            assertThat(context).doesNotHaveBean("dltListenerContainerFactory");
        });

        ProducerFactory<Object, Object> producerFactory = mock(ProducerFactory.class);
        when(producerFactory.getConfigurationProperties()).thenReturn(Map.of("bootstrap.servers", "localhost:9092"));
        KafkaTemplate<Object, Object> kafkaTemplate = mock(KafkaTemplate.class);
        ConsumerFactory<Object, Object> consumerFactory = mock(ConsumerFactory.class);
        when(consumerFactory.getConfigurationProperties()).thenReturn(Map.of("bootstrap.servers", "localhost:9092"));

        contextRunner
                .withBean(ProducerFactory.class, () -> producerFactory)
                .withBean(KafkaTemplate.class, () -> kafkaTemplate)
                .withBean(ConsumerFactory.class, () -> consumerFactory)
                .run(context -> {
                    assertThat(context).hasSingleBean(DeadLetterPublishingRecoverer.class);
                    assertThat(context).hasSingleBean(CommonErrorHandler.class);
                    assertThat(context).hasBean("dltListenerContainerFactory");
                    assertThat(context.getBean("dltListenerContainerFactory"))
                            .isInstanceOf(ConcurrentKafkaListenerContainerFactory.class);
                });
    }

    private MessageListenerContainer mockContainer() {
        MessageListenerContainer container = mock(MessageListenerContainer.class);
        when(container.getContainerProperties()).thenReturn(new ContainerProperties(ORDER_CREATED_TOPIC));
        return container;
    }

    private void assertTopic(NewTopic topic, String expectedName) {
        assertThat(topic.name()).isEqualTo(expectedName);
        assertThat(topic.numPartitions()).isEqualTo(1);
        assertThat(topic.replicationFactor()).isEqualTo((short) 1);
    }

    private String stringHeader(ProducerRecord<?, ?> record, String name) {
        Header header = record.headers().lastHeader(name);
        assertThat(header).as("header %s", name).isNotNull();
        return new String(header.value(), StandardCharsets.UTF_8);
    }

    private int intHeader(ProducerRecord<?, ?> record, String name) {
        Header header = record.headers().lastHeader(name);
        assertThat(header).as("header %s", name).isNotNull();
        return ByteBuffer.wrap(header.value()).getInt();
    }

    private long longHeader(ProducerRecord<?, ?> record, String name) {
        Header header = record.headers().lastHeader(name);
        assertThat(header).as("header %s", name).isNotNull();
        return ByteBuffer.wrap(header.value()).getLong();
    }
}
