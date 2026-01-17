package org.analyzer.processors;

import org.analyzer.entities.TransactionRequest;
import org.analyzer.entities.TransactionResponse;
import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter; // Импортируем Counter
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.math.BigDecimal;
import java.util.Collections;

public class Rule1HighAmountProcessor extends ProcessFunction<TransactionRequest, TransactionResponse> {

    public static final OutputTag<TransactionRequest> PASSED_RULE_1_TAG =
            new OutputTag<TransactionRequest>("passed-rule-1"){};

    private final BigDecimal threshold;

    // 1. Объявляем счетчик как transient
    // transient означает, что поле не будет сериализовано при передаче на TaskManager
    private transient Counter fraudDetectedCounter;

    public Rule1HighAmountProcessor(BigDecimal threshold) {
        this.threshold = threshold;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        fraudDetectedCounter = getRuntimeContext()
                .getMetricGroup()
                .addGroup("fraud_detection_metrics")
                .counter("fraud_detected_total");
    }

    @Override
    public void processElement(TransactionRequest request, Context context,
                               Collector<TransactionResponse> out) throws Exception {
        BigDecimal amount = request.getAmount();
        String curr = request.getCurrency();
        switch (curr){
            case "USD":
                amount = amount.multiply(BigDecimal.valueOf(80.0));
            case"EUR":
                amount = amount.multiply(BigDecimal.valueOf(90.0));
        }
        if (request.getAmount() != null && amount.compareTo(threshold) > 0) {
            // Правило сработало: немедленно отправляем во внешний поток (out)
            TransactionResponse response = TransactionResponse.builder()
                    .transactionId(request.getTransactionId())
                    .accountId(request.getAccountId())
                    .amount(request.getAmount())
                    .currency(request.getCurrency())
                    .country(request.getCountry())
                    .merchant(request.getMerchant())
                    .createdAt(request.getCreatedAt())
                    .source(request.getSource())
                    .result("FRAUD")
                    .rulesTriggered(Collections.singletonList("high_amount_rule"))
                    .build();
            out.collect(response);

            // 3. Увеличиваем счетчик при обнаружении фрода
            if (fraudDetectedCounter != null) { // Проверка на null (хотя open() гарантирует инициализацию)
                fraudDetectedCounter.inc();
            }
        } else {
            // Если правило не сработало, передаем транзакцию дальше по конвейеру
            context.output(PASSED_RULE_1_TAG, request);
        }
    }
}