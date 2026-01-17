package org.analyzer.processors;

import org.analyzer.entities.TransactionRequest;
import org.analyzer.entities.TransactionResponse;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.util.Collections;

public class Rule2VelocityProcessor extends KeyedProcessFunction<Long, TransactionRequest, TransactionResponse> {

    private static final OutputTag<TransactionRequest> PASSED_RULE_2_TAG =
            new OutputTag<TransactionRequest>("passed-rule-2"){};

    private final int maxTransactions;
    private final long windowMillis; // 60 000 мс для 1 минуты

    // Состояние для хранения счетчика транзакций в текущем окне
    private transient ValueState<Integer> countState;
    // Состояние для хранения таймера (когда окно должно закрыться)
    private transient ValueState<Long> timerState;

    // 1. Объявляем счетчик как transient
    // transient означает, что поле не будет сериализовано при передаче на TaskManager
    private transient Counter fraudDetectedCounter;

    public Rule2VelocityProcessor(int maxTransactions, long windowMillis) {
        this.maxTransactions = maxTransactions;
        this.windowMillis = windowMillis;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        countState = getRuntimeContext().getState(new ValueStateDescriptor<>("tx-count", Integer.class));
        timerState = getRuntimeContext().getState(new ValueStateDescriptor<>("timer", Long.class));

        fraudDetectedCounter = getRuntimeContext()
                .getMetricGroup()
                .addGroup("fraud_detection_metrics")
                .counter("fraud_detected_total");
    }

    @Override
    public void processElement(TransactionRequest request, Context context,
                               Collector<TransactionResponse> out) throws Exception {

        Integer currentCount = countState.value();
        if (currentCount == null) {
            currentCount = 0;
        }

        currentCount++;
        countState.update(currentCount);

        // 1. Устанавливаем таймер, если это первая транзакция в окне
        if (currentCount == 1) {
            long currentProcessingTime = context.timerService().currentProcessingTime();
            long expiryTime = currentProcessingTime + windowMillis;

            context.timerService().registerProcessingTimeTimer(expiryTime);
            timerState.update(expiryTime);
        }

        // 2. Проверяем правило: Сработало ли превышение лимита?
        if (currentCount > maxTransactions) {
            // Правило сработало: отправляем во внешний поток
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
                    .rulesTriggered(Collections.singletonList("velocity_rule"))
                    .build();
            out.collect(response);

            if (fraudDetectedCounter != null) { // Проверка на null (хотя open() гарантирует инициализацию)
                fraudDetectedCounter.inc();
            }

            // Очищаем состояние, чтобы не обрабатывать эту транзакцию дальше в этом окне
            countState.clear();

        } else {
            // Если правило не сработало, отправляем транзакцию на следующий этап (Rule 3)
            context.output(PASSED_RULE_2_TAG, request); // Используем новый тег для Rule 3
        }
    }

    // 3. Обработка срабатывания таймера (окно закрылось)
    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<TransactionResponse> out) throws Exception {
        // Окно закрылось. Очищаем состояние.
        countState.clear();
        timerState.clear();
    }
}
