package com.sciam.test.kafka;

import com.sciam.test.model.Message;
import com.sciam.test.service.AckPublisherService;
import com.sciam.test.service.MessageProcessorService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class MessageListener {
    private final MessageProcessorService messageProcessorService;
    private final AckPublisherService ackPublisherService;

    @KafkaListener(topics = "${kafka.input-topic}")
    public void onMessage(ConsumerRecord<String, Message> record, Acknowledgment ack) {

        Message input = record.value();

        log.info(
                "[LISTENER] reçu id={} key={} thread={} virtual={}",
                input != null ? input.getId() : "null",
                record.key(),
                Thread.currentThread().getName(),
                Thread.currentThread().isVirtual()
        );

        // si process() throw => PAS de ack.acknowledge()
        // donc pas de commit, donc retry possible (étape 2)
        Message okAck = messageProcessorService.process(input);

        ackPublisherService.sendOk(record.key(), okAck);

        // commit offset seulement si tout est OK
        ack.acknowledge();
    }
}
