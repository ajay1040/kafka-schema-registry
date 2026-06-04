package com.springboot.schemaRegsitry.poc.controller;

import com.springboot.schemaRegsitry.poc.dto.Employee;
import com.springboot.schemaRegsitry.poc.producer.KafkaAvroProducer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class EventController {

    @Autowired
    public KafkaAvroProducer kafkaAvroProducer;

    @PostMapping("/events")
    public ResponseEntity<String> sendMessages(@RequestBody Employee employee) {
        kafkaAvroProducer.sendMessage(employee);
        return ResponseEntity.ok("Message sent successfully");
    }
}
