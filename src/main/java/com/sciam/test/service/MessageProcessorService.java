package com.sciam.test.service;

import com.sciam.test.model.Message;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import java.time.Instant;
import java.util.concurrent.Executor;

/**
 * Service réactif utilisant Project Reactor et Reactor Kafka.
 * 
 * TODO pour le candidat:
 * - Transformer ce code réactif en code impératif utilisant les Virtual Threads
 * - Utiliser @KafkaListener au lieu de KafkaReceiver
 * - Utiliser KafkaTemplate au lieu de KafkaSender
 * - Retirer toutes les dépendances à Project Reactor (Mono, Flux, etc.)
 * - Configurer les Virtual Threads dans l'application
 */


/** DONE:
 *  Reactor éliminé
 * subscribe() éliminé
 *  listeners Kafka utilisent les Virtual Threads
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class MessageProcessorService {

    private final KafkaTemplate<String, Message> kafkaTemplate;
    private final Executor taskExecutor; // Virtual Threads

    @Value("${kafka.output-topic}")
    private String outputTopic;

    @KafkaListener(topics = "${kafka.input-topic}")
    public void onMessage(Message inputMessage) {

        log.info("[RETRY-CHECK] tentative id={}", inputMessage.getId());

        log.info(
                "Message reçu id={} | thread={} | virtual={}",
                inputMessage.getId(),
                Thread.currentThread().getName(),
                Thread.currentThread().isVirtual()
        );

        //aappel direct no taskExecutor.execute!
        process(inputMessage);
    }



    public Message  process(Message inputMessage) {
        //   tester KO
        if (inputMessage.getContent() != null && inputMessage.getContent().contains("ERROR")) {
            throw new IllegalStateException("Erreur métier simulée");
        }
        try {
            simulateProcessing();

            Message ackMessage = createAckMessage(inputMessage);

            sendAck(inputMessage.getId(), ackMessage);

            log.info("Message traité OK id={} | thread={} | virtual={}",
                    inputMessage.getId(),
                    Thread.currentThread().getName(),
                    Thread.currentThread().isVirtual());

        } catch (Exception e) {
            log.error("Erreur traitement message id={}",inputMessage.getId(), e);
        }


   //  Thread.sleep(100);


        return Message.builder().id(inputMessage.getId()).content("ACK ="+inputMessage.getContent())
                .timestamp(Instant.now())
                .status("PROCESSED")
                .build();
    }

    private void simulateProcessing() {
        try {
            Thread.sleep(100); //Simuler un traitement (délai de 100ms)
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("process interrompu", e);
        }
    }

     Message createAckMessage(Message inputMessage) {
        return Message.builder()
                .id(inputMessage.getId())
                .content("ACK: " + inputMessage.getContent())
                .timestamp(Instant.now())
                .status("PROCESSED")
                .build();
    }

    private void sendAck(String key, Message ackMessage) {
        kafkaTemplate.send(outputTopic, key, ackMessage);

        log.info("ACK envoyé key={} | status={} | thread={} | virtual={}",
                key,
                ackMessage.getStatus(),
                Thread.currentThread().getName(),
                Thread.currentThread().isVirtual());
    }
}


