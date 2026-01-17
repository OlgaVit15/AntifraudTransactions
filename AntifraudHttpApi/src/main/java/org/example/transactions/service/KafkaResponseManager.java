package org.example.transactions.service;

import org.example.transactions.dto.TransactionResponse;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

@Component
@Slf4j
public class KafkaResponseManager {

    private final ConcurrentMap<String, CompletableFuture<TransactionResponse>> futures = new ConcurrentHashMap<>();

    public CompletableFuture<TransactionResponse> registerWaitingResponse(String transactionId) {
        CompletableFuture<TransactionResponse> future = new CompletableFuture<>();
        futures.put(transactionId, future);
        log.debug("Registered CompletableFuture for transaction ID: {}", transactionId);
        return future;
    }

    public void completeResponse(String transactionId, TransactionResponse response) {
        CompletableFuture<TransactionResponse> future = futures.remove(transactionId);
        if (future != null) {
            future.complete(response);
            log.debug("Completed CompletableFuture for transaction ID: {}", transactionId);
        } else {
            log.warn("No CompletableFuture found for transaction ID: {}. Response might be too late or already processed.", transactionId);
        }
    }

    public void cancelResponse(String transactionId, Throwable ex) {
        CompletableFuture<TransactionResponse> future = futures.remove(transactionId);
        if (future != null) {
            future.completeExceptionally(ex);
            log.debug("Canceled CompletableFuture for transaction ID: {}", transactionId);
        }
    }
}