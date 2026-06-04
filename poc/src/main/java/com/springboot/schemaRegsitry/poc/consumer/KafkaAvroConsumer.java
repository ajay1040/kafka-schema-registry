package com.springboot.schemaRegsitry.poc.consumer;

import com.springboot.schemaRegsitry.poc.dto.Employee;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class KafkaAvroConsumer {


    private final Logger log = LoggerFactory.getLogger(KafkaAvroConsumer.class);

    @KafkaListener(topics = "${topic.name}")
    public void read(ConsumerRecord<String, Employee> consumerRecord){
       String key = consumerRecord.key();
       Employee value = consumerRecord.value();
        log.info("Received message: key {} , value {}", key, value.toString());
    }
}
