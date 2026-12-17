package com.nishanth.orderservice.config;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.BiFunction;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.DeferredImportSelector;
import org.springframework.context.annotation.Import;
import org.springframework.core.Ordered;
import org.springframework.core.type.AnnotationMetadata;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
@Import(KafkaErrorHandlingImportSelector.class)
public class KafkaConfig {

    @Bean
    public NewTopic orderCreatedTopic(@Value("${app.kafka.topics.order-created}") String topicName) {
        return TopicBuilder.name(topicName)
                .partitions(1)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic orderCreatedDltTopic(@Value("${app.kafka.topics.order-created-dlt}") String topicName) {
        return TopicBuilder.name(topicName)
                .partitions(1)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic inventoryResultsTopic(@Value("${app.kafka.topics.inventory-results}") String topicName) {
        return TopicBuilder.name(topicName)
                .partitions(1)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic inventoryResultsDltTopic(@Value("${app.kafka.topics.inventory-results-dlt}") String topicName) {
        return TopicBuilder.name(topicName)
                .partitions(1)
                .replicas(1)
                .build();
    }
}

class KafkaErrorHandlingImportSelector implements DeferredImportSelector, Ordered {

    @Override
    public String[] selectImports(AnnotationMetadata importingClassMetadata) {
        return new String[] {KafkaErrorHandlingConfiguration.class.getName()};
    }

    @Override
    public int getOrder() {
        return Ordered.LOWEST_PRECEDENCE;
    }
}

class KafkaErrorHandlingConfiguration {

    @Bean
    @ConditionalOnBean({KafkaTemplate.class, ProducerFactory.class})
    public DeadLetterPublishingRecoverer deadLetterPublishingRecoverer(
            KafkaTemplate<?, ?> kafkaTemplate,
            ProducerFactory<?, ?> producerFactory,
            @Value("${app.kafka.topics.order-created}") String orderCreatedTopic,
            @Value("${app.kafka.topics.order-created-dlt}") String orderCreatedDltTopic,
            @Value("${app.kafka.topics.inventory-results}") String inventoryResultsTopic,
            @Value("${app.kafka.topics.inventory-results-dlt}") String inventoryResultsDltTopic) {
        Map<String, Object> byteProducerConfigs = new HashMap<>(producerFactory.getConfigurationProperties());
        byteProducerConfigs.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        byteProducerConfigs.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        DefaultKafkaProducerFactory<Object, byte[]> byteProducerFactory =
                new DefaultKafkaProducerFactory<>(byteProducerConfigs);
        KafkaTemplate<Object, byte[]> byteArrayKafkaTemplate = new KafkaTemplate<>(byteProducerFactory);

        return buildDeadLetterPublishingRecoverer(
                byteArrayKafkaTemplate,
                kafkaTemplate,
                orderCreatedTopic,
                orderCreatedDltTopic,
                inventoryResultsTopic,
                inventoryResultsDltTopic
        );
    }

    DeadLetterPublishingRecoverer buildDeadLetterPublishingRecoverer(
            KafkaOperations<?, ?> byteArrayTemplate,
            KafkaOperations<?, ?> jsonTemplate,
            String orderCreatedTopic,
            String orderCreatedDltTopic,
            String inventoryResultsTopic,
            String inventoryResultsDltTopic) {
        Map<Class<?>, KafkaOperations<?, ?>> templates = new LinkedHashMap<>();
        templates.put(byte[].class, byteArrayTemplate);
        templates.put(Object.class, jsonTemplate);

        BiFunction<ConsumerRecord<?, ?>, Exception, TopicPartition> destinationResolver = (record, ex) -> {
            String sourceTopic = record.topic();
            String dltTopic;
            if (orderCreatedTopic.equals(sourceTopic)) {
                dltTopic = orderCreatedDltTopic;
            } else if (inventoryResultsTopic.equals(sourceTopic)) {
                dltTopic = inventoryResultsDltTopic;
            } else {
                dltTopic = sourceTopic + ".DLT";
            }
            return new TopicPartition(dltTopic, record.partition());
        };

        return new DeadLetterPublishingRecoverer(templates, destinationResolver);
    }

    @Bean
    @ConditionalOnBean(DeadLetterPublishingRecoverer.class)
    public CommonErrorHandler kafkaErrorHandler(
            DeadLetterPublishingRecoverer deadLetterPublishingRecoverer,
            @Value("${app.kafka.retry.backoff-ms:500}") long backoffMs,
            @Value("${app.kafka.retry.max-attempts:3}") long maxAttempts) {
        DefaultErrorHandler errorHandler = new DefaultErrorHandler(
                deadLetterPublishingRecoverer,
                new FixedBackOff(backoffMs, maxAttempts)
        );
        errorHandler.setCommitRecovered(true);
        errorHandler.addNotRetryableExceptions(
                IllegalArgumentException.class,
                SerializationException.class
        );
        return errorHandler;
    }

    @Bean("dltListenerContainerFactory")
    @ConditionalOnBean(ConsumerFactory.class)
    public ConcurrentKafkaListenerContainerFactory<String, byte[]> dltListenerContainerFactory(
            ConsumerFactory<?, ?> consumerFactory) {
        Map<String, Object> dltConsumerConfigs = new HashMap<>(consumerFactory.getConfigurationProperties());
        dltConsumerConfigs.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        dltConsumerConfigs.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        dltConsumerConfigs.remove(ErrorHandlingDeserializer.KEY_DESERIALIZER_CLASS);
        dltConsumerConfigs.remove(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS);

        DefaultKafkaConsumerFactory<String, byte[]> dltConsumerFactory =
                new DefaultKafkaConsumerFactory<>(dltConsumerConfigs);

        ConcurrentKafkaListenerContainerFactory<String, byte[]> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(dltConsumerFactory);
        factory.setCommonErrorHandler(new DefaultErrorHandler(new FixedBackOff(0L, 0L)));
        return factory;
    }

    @Bean("inventoryBatchListenerContainerFactory")
    @ConditionalOnBean({ConsumerFactory.class, CommonErrorHandler.class})
    public ConcurrentKafkaListenerContainerFactory<Object, Object> inventoryBatchListenerContainerFactory(
            ConsumerFactory<?, ?> consumerFactory,
            CommonErrorHandler kafkaErrorHandler,
            @Value("${app.kafka.consumer.inventory-batch-max-poll-records:100}") int maxPollRecords) {
        Map<String, Object> batchConsumerConfigs = new HashMap<>(consumerFactory.getConfigurationProperties());
        batchConsumerConfigs.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, maxPollRecords);

        DefaultKafkaConsumerFactory<Object, Object> batchConsumerFactory =
                new DefaultKafkaConsumerFactory<>(batchConsumerConfigs);

        ConcurrentKafkaListenerContainerFactory<Object, Object> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(batchConsumerFactory);
        factory.setBatchListener(true);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.BATCH);
        factory.setCommonErrorHandler(kafkaErrorHandler);
        return factory;
    }
}
