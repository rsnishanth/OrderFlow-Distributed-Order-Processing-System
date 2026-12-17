package com.nishanth.orderservice.event;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Component;

@Component
public class DeadLetterTopicListener {

    private static final Logger log = LoggerFactory.getLogger(DeadLetterTopicListener.class);
    private static final int MAX_PAYLOAD_PREVIEW_CHARS = 500;

    @KafkaListener(
            topics = {
                    "${app.kafka.topics.order-created-dlt}",
                    "${app.kafka.topics.inventory-results-dlt}"
            },
            groupId = "${app.kafka.consumer.dlt-group-id}",
            containerFactory = "dltListenerContainerFactory"
    )
    public void onDeadLetter(ConsumerRecord<String, byte[]> record) {
        Headers headers = record.headers();
        String originalTopic = stringHeader(headers, KafkaHeaders.DLT_ORIGINAL_TOPIC);
        String originalPartition = intHeader(headers, KafkaHeaders.DLT_ORIGINAL_PARTITION);
        String originalOffset = longHeader(headers, KafkaHeaders.DLT_ORIGINAL_OFFSET);
        String originalGroup = stringHeader(headers, KafkaHeaders.DLT_ORIGINAL_CONSUMER_GROUP);
        String exceptionFqcn = stringHeader(headers, KafkaHeaders.DLT_EXCEPTION_FQCN);
        String exceptionMessage = stringHeader(headers, KafkaHeaders.DLT_EXCEPTION_MESSAGE);
        String payloadPreview = payloadPreview(record.value());

        log.error(
                "Observed DLT record topic={}, partition={}, offset={}, key={}, originalTopic={}, "
                        + "originalPartition={}, originalOffset={}, originalGroup={}, exception={}, "
                        + "exceptionMessage={}, payloadPreview={}",
                record.topic(),
                record.partition(),
                record.offset(),
                record.key(),
                originalTopic,
                originalPartition,
                originalOffset,
                originalGroup,
                exceptionFqcn,
                exceptionMessage,
                payloadPreview
        );
    }

    private String stringHeader(Headers headers, String name) {
        Header header = headers.lastHeader(name);
        if (header == null || header.value() == null) {
            return "n/a";
        }
        return new String(header.value(), StandardCharsets.UTF_8);
    }

    private String intHeader(Headers headers, String name) {
        Header header = headers.lastHeader(name);
        if (header == null || header.value() == null) {
            return "n/a";
        }
        byte[] value = header.value();
        if (value.length == Integer.BYTES) {
            return Integer.toString(ByteBuffer.wrap(value).getInt());
        }
        return new String(value, StandardCharsets.UTF_8);
    }

    private String longHeader(Headers headers, String name) {
        Header header = headers.lastHeader(name);
        if (header == null || header.value() == null) {
            return "n/a";
        }
        byte[] value = header.value();
        if (value.length == Long.BYTES) {
            return Long.toString(ByteBuffer.wrap(value).getLong());
        }
        return new String(value, StandardCharsets.UTF_8);
    }

    private String payloadPreview(byte[] payload) {
        if (payload == null) {
            return "<null>";
        }
        String text = new String(payload, StandardCharsets.UTF_8);
        if (text.length() <= MAX_PAYLOAD_PREVIEW_CHARS) {
            return text;
        }
        return text.substring(0, MAX_PAYLOAD_PREVIEW_CHARS) + "...(truncated)";
    }
}
