package com.elzakaria.kafkatx;

import lombok.SneakyThrows;
import org.springframework.boot.CommandLineRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Configuration
public class TestRun {

    @Bean
    public CommandLineRunner runstuff(final MyService myService){
        return args ->  {
            myService.sendStuff();
        };
    }


    @Component
    public class MyService{
        private KafkaTemplate<String, String> kafkaTemplate;

        public MyService(final KafkaTemplate<String, String> kafkaTemplate) {
            this.kafkaTemplate = kafkaTemplate;
        }


        ///
        /// showcase transaction management
        ///
        @Transactional
        @SneakyThrows
        public void sendStuff(){
            kafkaTemplate.send("newTopic222", "Hello");
            Thread.sleep(60000);  // <= Check kafka ui message appears as KAFKA_CLUSTERS_0_PROPERTIES_ISOLATION_LEVEL: read_uncommitted is set
            //*
            kafkaTemplate.send("newTopic222", "Hello2");
            //*/
            Thread.sleep(60000);
            kafkaTemplate.send("newTopic222", "Hello3");
            /*
            Kafka always assigns sequential offsets to all messages including aborted ones — the offsets are never reused or compacted away.
             So with a rolled-back transaction you'll see gaps when consuming with read_committed:
             */
            throw new RuntimeException("Demo simulation Kafka error Transactionnal style");
        }
    }
}
