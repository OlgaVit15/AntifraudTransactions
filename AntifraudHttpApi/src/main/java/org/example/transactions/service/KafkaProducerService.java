package org.example.transactions.service;

import org.example.transactions.dto.TransactionRequest;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
@Slf4j
@EnableKafka
public class KafkaProducerService {
    @Autowired
    KafkaTemplate<String, TransactionRequest> kafkaTemplate;

    @Value("${kafka.topic.request}")
    private String requestTopic;


    public void sendTransactionRequest(TransactionRequest request) {
        log.info("Sending transaction request to Kafka topic '{}': {}", requestTopic, request);
        try {

            kafkaTemplate.send(requestTopic, request.getTransactionId(), request);
            log.info("Transaction request sent successfully with ID: {}", request.getTransactionId());
        } catch (Exception e) {
            log.error("Error sending transaction request to Kafka: {}", e.getMessage(), e);
            throw new RuntimeException("Failed to send transaction request to Kafka", e);
        }
    }
}