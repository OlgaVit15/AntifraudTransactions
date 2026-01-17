package org.example.transactions.listener;

import org.example.transactions.dto.TransactionResponse;
import org.example.transactions.entity.ProcessedTransaction;
import org.example.transactions.repository.ProcessedTransactionRepository;
import org.example.transactions.service.KafkaResponseManager;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@Slf4j
public class KafkaResponseListener {
    private final KafkaResponseManager kafkaResponseManager;

    @KafkaListener(topics = "${kafka.topic.response}", containerFactory = "responseKafkaListenerContainerFactory")
    public void listenTransactionResponse(@Payload TransactionResponse response,
                                          @Header(KafkaHeaders.RECEIVED_KEY) String key) { // key здесь - transactionId
        log.info("Kafka Response Listener received response for transaction_id='{}', account_id='{}': {}", response.getTransactionId(), response.getAccountId(), response);

        log.info("Received response: {}", response);
        log.info("Received key: {}", key);


        // --- Шаг 1: Завершить ожидающий CompletableFuture ---
        kafkaResponseManager.completeResponse(response.getTransactionId(), response);
    }
}