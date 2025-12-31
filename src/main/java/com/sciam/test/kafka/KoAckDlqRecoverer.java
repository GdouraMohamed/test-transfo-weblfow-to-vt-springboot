package com.sciam.test.kafka;

import com.sciam.test.model.Message;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.stereotype.Component;

import java.time.Instant;

@Slf4j
@Component
@RequiredArgsConstructor
public class KoAckDlqRecoverer implements ConsumerRecordRecoverer {

    private final KafkaTemplate<String, Message> kafkaTemplate;

    @Value("${kafka.output-topic}")
    private String outputTopic;

    @Value("${kafka.dlq-topic:input-topic.DLQ}")
    private String dlqTopic;

    @Override
    public void accept(ConsumerRecord<?, ?> record, Exception ex) {

        Object value = record.value();
        if (!(value instanceof Message msg)) {
            log.error("DLQ: payload inattendu: {}", value, ex);
            return;
        }

        String key = record.key() != null ? record.key().toString() : msg.getId();

        log.error(
                "Retries épuisés, on bascule KO + DLQ. topic={} partition={} offset={} key={}",
                record.topic(), record.partition(), record.offset(), key, ex
        );

        // ACK KO!
        Message ko = Message.builder()
                .id(msg.getId())
                .content("ACK_KO: " + msg.getContent())
                .timestamp(Instant.now())
                .status("KO")
                .build();

        kafkaTemplate.send(outputTopic, key, ko);

        // DLQ origial
        kafkaTemplate.send(dlqTopic, key, msg);
    }
}
