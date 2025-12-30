package com.sciam.test.config;

import com.sciam.test.model.Message;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.*;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerializer;
import java.util.HashMap;
import java.util.Map;

@Configuration
public class KafkaConfig {

    /** Valeurs  depuis application.yml*/
    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${spring.kafka.consumer.group-id}")
    private String groupId;

    /** 1. Migration du code réactif vers impératif
     * remplace reactor-kafka
     * factory est utilisée par @KafkaListener.
     * Plus de KafkaReceiver/ Flux/subscribe().
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Message>
    kafkaListenerContainerFactory() {

        ConcurrentKafkaListenerContainerFactory<String, Message> factory =
                new ConcurrentKafkaListenerContainerFactory<>();

        factory.setConsumerFactory(consumerFactory());

        // Concurrence  simple
        factory.setConcurrency(1);

        return factory;
    }

    /**
     * Consumer Kafka classic
     *  La config Reactor est supprimée
     */
    @Bean
    public ConsumerFactory<String, Message> consumerFactory() {
        Map<String, Object> props  = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        // Sécurité JSON
        props.put(JsonDeserializer.TRUSTED_PACKAGES, "com.sciam.test.model");
        props.put(JsonDeserializer.VALUE_DEFAULT_TYPE, Message.class);
        // On repart du début si besoin
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        return new  DefaultKafkaConsumerFactory<>(props);
    }

    /** Utilisé par KafkaTemplate dans le service métier.
     */
    @Bean
    public ProducerFactory<String, Message> producerFactory() {

        Map<String, Object> props = new HashMap<>();

        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);

        // ACK
        props.put(ProducerConfig.ACKS_CONFIG, "all");

        return new DefaultKafkaProducerFactory<>(props);
    }

    /** KafkaTemplate ici pour remplacer  KafkaSender réactif  */
    @Bean
    public KafkaTemplate<String, Message> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }

    /** 2. Configuration des Virtual Threads
     * Le listener Kafka délegue le traitement au Executor VT dans le service
     */
}
