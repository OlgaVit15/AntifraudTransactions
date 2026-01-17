package org.example.transactions.controller;
import org.example.transactions.entity.ProcessedTransaction;
import org.example.transactions.dto.TransactionRequest;
import org.example.transactions.dto.TransactionResponse;
import org.example.transactions.repository.ProcessedTransactionRepository;
import org.example.transactions.service.KafkaProducerService;
import org.example.transactions.service.KafkaResponseManager;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@RestController
@RequestMapping("/transactions")
@RequiredArgsConstructor
@Slf4j
public class TransactionController {

    private final KafkaProducerService kafkaProducerService;
    private final KafkaResponseManager kafkaResponseManager;
    private final ProcessedTransactionRepository processedTransactionRepository;

    @PostMapping
    public CompletableFuture<ResponseEntity<TransactionResponse>> postTransaction(@RequestBody TransactionRequest request) {
        // 1. Проверка и генерация ID (исправлен синтаксис ||)
        String tid = request.getTransactionId();
        if (tid == null || tid.isEmpty()) {
            tid = UUID.randomUUID().toString();
            request.setTransactionId(tid);
        }

        log.info("Received POST /transactions request: {}", request);

        // 2. Регистрация будущего ответа в менеджере
        CompletableFuture<TransactionResponse> future = kafkaResponseManager.registerWaitingResponse(tid);

        try {
            // 3. Отправка запроса в Kafka
            kafkaProducerService.sendTransactionRequest(request);
        } catch (Exception e) {
            // Если не удалось даже отправить в Kafka, сразу возвращаем ошибку
            kafkaResponseManager.cancelResponse(tid, e);
            return CompletableFuture.completedFuture(
                    ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).build()
            );
        }

        // 4. Возвращаем цепочку обработки (Spring сам дождется завершения)
        return future
                .orTimeout(70, TimeUnit.SECONDS) // Ждем ответа 30 секунд
                .thenApply(ResponseEntity::ok)   // Если пришел успех — возвращаем 200 OK
                .exceptionally(ex -> {           // Блок обработки ошибок
                    log.error("Async error for ID {}: {}", request.getTransactionId(), ex.getMessage());

                    // Удаляем ожидание из менеджера, чтобы не было утечки памяти
                    kafkaResponseManager.cancelResponse(request.getTransactionId(), ex);

                    HttpStatus status = HttpStatus.INTERNAL_SERVER_ERROR;
                    String result = "ERROR";
                    String rule = "internal_error";

                    // Проверяем, была ли ошибка вызвана таймаутом
                    if (ex instanceof TimeoutException || (ex.getCause() != null && ex.getCause() instanceof TimeoutException)) {
                        status = HttpStatus.REQUEST_TIMEOUT;
                        result = "TIMEOUT";
                        rule = "processing_timeout";
                    }

                    return ResponseEntity.status(status)
                            .body(TransactionResponse.builder()
                                    .transactionId(request.getTransactionId())
                                    .result(result)
                                    .rulesTriggered(List.of(rule))
                                    .build());
                });
    }

    @GetMapping
    public ResponseEntity<List<ProcessedTransaction>> getTransactions(
            @RequestParam("id") String transactionId,
            @RequestParam("account_id") Long accountId) {
        log.info("Received GET /transactions request for transactionId='{}', accountId='{}'", transactionId, accountId);
        List<ProcessedTransaction> transactions = processedTransactionRepository.findByTransactionIdAndAccountId(transactionId, accountId);
        if (transactions.isEmpty()) {
            return ResponseEntity.noContent().build();
        }
        return ResponseEntity.ok(transactions);
    }
}