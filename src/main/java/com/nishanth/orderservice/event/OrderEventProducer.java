package com.nishanth.orderservice.event;

import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class OrderEventProducer {

    private static final Logger log = LoggerFactory.getLogger(OrderEventProducer.class);

    private final KafkaTemplate<String, OrderCreatedEvent> kafkaTemplate;
    private final String orderCreatedTopic;

    public OrderEventProducer(
            KafkaTemplate<String, OrderCreatedEvent> kafkaTemplate,
            @Value("${app.kafka.topics.order-created}") String orderCreatedTopic) {
        this.kafkaTemplate = kafkaTemplate;
        this.orderCreatedTopic = orderCreatedTopic;
    }

    public void publishOrderCreated(OrderCreatedEvent event) {
        String key = event.orderId().toString();
        try {
            kafkaTemplate.send(orderCreatedTopic, key, event).get(5, TimeUnit.SECONDS);
            log.info("Published OrderCreatedEvent for orderId={} to topic={}", event.orderId(), orderCreatedTopic);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(
                    "Interrupted while publishing OrderCreatedEvent for orderId=" + event.orderId(), ex);
        } catch (Exception ex) {
            throw new IllegalStateException(
                    "Failed to publish OrderCreatedEvent for orderId=" + event.orderId()
                            + " to topic=" + orderCreatedTopic, ex);
        }
    }
}
