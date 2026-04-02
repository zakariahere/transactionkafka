package com.elzakaria.kafkatx;


import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.transaction.KafkaTransactionManager;

import java.util.Map;

import static org.apache.kafka.clients.producer.ProducerConfig.*;

@Configuration
public class KafkaSetupConfiguration {

    public static final String DEMOTX_PROJ = "demotx_proj";

    @Bean
    public ProducerFactory<String, String> kafkaProducerFactory(){
        return new DefaultKafkaProducerFactory<>(Map.of(
                BOOTSTRAP_SERVERS_CONFIG, "localhost:9092",
                ACKS_CONFIG, "all",
                TRANSACTIONAL_ID_CONFIG, DEMOTX_PROJ,
                TRANSACTION_TIMEOUT_CONFIG, 900000,
                KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class
        ));
    }

    @Bean
    public KafkaTransactionManager<String, String> kafkaTransactionManager(){
        return new KafkaTransactionManager<>(this.kafkaProducerFactory());
    }

    @Bean
    public KafkaTemplate<String,String> kafkaTemplate(){
        return new KafkaTemplate<>(kafkaProducerFactory());
    }
}
