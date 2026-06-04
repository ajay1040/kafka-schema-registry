package com.springboot.schemaRegsitry.poc.producer;

import com.springboot.schemaRegsitry.poc.dto.Employee;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;

@Service
public class KafkaAvroProducer {

    private static final Logger log = LoggerFactory.getLogger(KafkaAvroProducer.class);

    @Value("${topic.name}")
    private String employeeTopic;

    @Autowired
    private KafkaTemplate<String, Employee> kafkaTemplate;

    public void sendMessage(Employee employee) {
       CompletableFuture<SendResult<String, Employee>> future = kafkaTemplate.send(employeeTopic, UUID.randomUUID().toString(),employee);
       future.whenComplete((result, ex) -> {
           if (ex != null) {
               log.error("Failed to send message to Kafka topic: {}", employeeTopic, ex);
           } else {
               log.info("Message sent successfully to Kafka topic: {} with offset: {}", employeeTopic, result.getRecordMetadata().offset());
           }
       });
    }


}
