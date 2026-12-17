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

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final String orderCreatedTopic;

    public OrderEventProducer(
            KafkaTemplate<String, Object> kafkaTemplate,
            @Value("${app.kafka.topics.order-created}") String orderCreatedTopic) {
        this.kafkaTemplate = kafkaTemplate;
        this.orderCreatedTopic = orderCreatedTopic;
    }

    public void publish(String topic, String key, Object event) {
        String eventName = event.getClass().getSimpleName();
        try {
            kafkaTemplate.send(topic, key, event).get(5, TimeUnit.SECONDS);
            log.info("Published {} for key={} to topic={}", eventName, key, topic);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(
                    "Interrupted while publishing " + eventName + " for key=" + key + " to topic=" + topic, ex);
        } catch (Exception ex) {
            throw new IllegalStateException(
                    "Failed to publish " + eventName + " for key=" + key + " to topic=" + topic, ex);
        }
    }

    public void publishOrderCreated(OrderCreatedEvent event) {
        publish(orderCreatedTopic, event.orderId().toString(), event);
    }
}
