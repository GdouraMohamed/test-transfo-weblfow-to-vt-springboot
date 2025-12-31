package com.sciam.test.config;

import com.sciam.test.kafka.KoAckDlqRecoverer;
import com.sciam.test.model.Message;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;
@Configuration
public class KafkaErrorHandlingConfig {

    @Value("${kafka.retry.backoff-ms:200}")
    private long backoffMs;

    @Value("${kafka.retry.max-attempts:3}")
    private long maxAttempts;

    @Value("${kafka.dlq-topic:input-topic.DLQ}")
    private String dlqTopic;

    @Bean
    public DeadLetterPublishingRecoverer dlqRecoverer(KafkaTemplate<String, Message> kafkaTemplate) {
        return new DeadLetterPublishingRecoverer(
                kafkaTemplate,
                (ConsumerRecord<?, ?> record, Exception ex) -> new TopicPartition(dlqTopic, record.partition())
        );
    }

    @Bean
    public DefaultErrorHandler defaultErrorHandler(KoAckDlqRecoverer recoverer) {

        FixedBackOff backOff = new FixedBackOff(backoffMs, maxAttempts);

        DefaultErrorHandler handler =
                new DefaultErrorHandler(recoverer, backOff);

        //  oncommit l'offset apres DLQ
        handler.setCommitRecovered(true);

        return handler;
    }

}
