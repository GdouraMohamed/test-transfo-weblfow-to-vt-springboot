package com.sciam.test.service;

import com.sciam.test.model.Message;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.kafka.receiver.KafkaReceiver;
import reactor.kafka.receiver.ReceiverRecord;
import reactor.kafka.sender.KafkaSender;
import reactor.kafka.sender.SenderRecord;

import jakarta.annotation.PostConstruct;
import java.time.Duration;
import java.time.Instant;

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
@Slf4j
@Service
@RequiredArgsConstructor
public class MessageProcessorService {

    private final KafkaReceiver<String, Message> kafkaReceiver;
    private final KafkaSender<String, Message> kafkaSender;

    @Value("${kafka.output-topic}")
    private String outputTopic;

    @PostConstruct
    public void startConsuming() {
        consumeMessages()
                .subscribe(
                        record -> log.info("Message traité avec succès: {}", record.key()),
                        error -> log.error("Erreur lors du traitement des messages", error),
                        () -> log.info("Flux de consommation terminé")
                );
    }

    /**
     * Consomme les messages du topic d'entrée de manière réactive.
     * Chaque message est traité, transformé en ACK, puis envoyé au topic de sortie.
     */
    public Flux<ReceiverRecord<String, Message>> consumeMessages() {
        return kafkaReceiver.receive()
                .doOnNext(record -> log.info("Message reçu - Key: {}, Value: {}", 
                        record.key(), record.value()))
                .flatMap(this::processMessage)
                .doOnNext(record -> log.info("ACK envoyé pour le message: {}", record.key()))
                .doOnError(error -> log.error("Erreur lors du traitement", error));
    }

    /**
     * Traite un message de manière réactive:
     * 1. Simule un traitement (délai de 100ms)
     * 2. Crée un message ACK
     * 3. Envoie l'ACK au topic de sortie
     * 4. Commit l'offset du message d'entrée
     */
    private Mono<ReceiverRecord<String, Message>> processMessage(ReceiverRecord<String, Message> record) {
        return Mono.just(record)
                // Simule un traitement asynchrone
                .delayElement(Duration.ofMillis(100))
                // Traite le message
                .flatMap(rec -> {
                    Message inputMessage = rec.value();
                    log.debug("Traitement du message: {}", inputMessage);

                    // Crée le message ACK
                    Message ackMessage = createAckMessage(inputMessage);

                    // Envoie l'ACK
                    return sendAck(rec.key(), ackMessage)
                            .thenReturn(rec);
                })
                // Commit l'offset
                .doOnNext(rec -> rec.receiverOffset().acknowledge())
                .onErrorResume(error -> {
                    log.error("Erreur lors du traitement du message {}: {}", 
                            record.key(), error.getMessage());
                    // En cas d'erreur, on commit quand même pour éviter de bloquer
                    record.receiverOffset().acknowledge();
                    return Mono.empty();
                });
    }

    /**
     * Crée un message ACK à partir du message d'entrée.
     */
    private Message createAckMessage(Message inputMessage) {
        return Message.builder()
                .id(inputMessage.getId())
                .content("ACK: " + inputMessage.getContent())
                .timestamp(Instant.now())
                .status("PROCESSED")
                .build();
    }

    /**
     * Envoie un message ACK au topic de sortie de manière réactive.
     */
    private Mono<Void> sendAck(String key, Message ackMessage) {
        ProducerRecord<String, Message> producerRecord = 
                new ProducerRecord<>(outputTopic, key, ackMessage);

        return kafkaSender.send(Mono.just(SenderRecord.create(producerRecord, key)))
                .doOnNext(result -> {
                    if (result.exception() != null) {
                        log.error("Erreur lors de l'envoi de l'ACK: {}", result.exception().getMessage());
                    } else {
                        log.debug("ACK envoyé avec succès - Topic: {}, Partition: {}, Offset: {}",
                                result.recordMetadata().topic(),
                                result.recordMetadata().partition(),
                                result.recordMetadata().offset());
                    }
                })
                .then();
    }
}
