package com.sciam.test.service;

import com.sciam.test.model.Message;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Slf4j
@Service
@RequiredArgsConstructor
public class AckPublisherService {
    private final KafkaTemplate<String, Message> kafkaTemplate;

    @Value("${kafka.output-topic}")
    private String outputTopic;


    public void sendOk(String key,Message ack){
        kafkaTemplate.send(outputTopic,key,ack);
        log.info("Ack OKK envoyé key={} status={}",key,ack.getStatus());

    }


    public void sendKo(String key,Message ack){
        kafkaTemplate.send(outputTopic,key,ack);
        log.info("Ack Ko envoyé key={} status={}",key,ack.getStatus());
    }
}
