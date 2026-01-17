package org.analyzer.processors;

import org.analyzer.entities.TransactionRequest;
import org.analyzer.entities.TransactionResponse;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.util.Collections;

public class Rule3CountryProcessor extends KeyedProcessFunction<Long, TransactionRequest, TransactionResponse> {

    private final long maxTimeDifferenceMillis; // 60 000 мс для 1 минуты

    // Состояние для хранения последней страны и времени
    private transient ValueState<String> lastCountryState;
    private transient ValueState<Long> lastTimeState;
    private transient Counter fraudDetectedCounter;

    public Rule3CountryProcessor(long maxTimeDifferenceMillis) {
        this.maxTimeDifferenceMillis = maxTimeDifferenceMillis;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        lastCountryState = getRuntimeContext().getState(new ValueStateDescriptor<>("last-country", String.class));
        lastTimeState = getRuntimeContext().getState(new ValueStateDescriptor<>("last-time", Long.class));

        fraudDetectedCounter = getRuntimeContext()
                .getMetricGroup()
                .addGroup("fraud_detection_metrics")
                .counter("fraud_detected_total");
    }

    @Override
    public void processElement(TransactionRequest request, Context context,
                               Collector<TransactionResponse> out) throws Exception {

        String lastCountry = lastCountryState.value();
        Long lastTime = lastTimeState.value();
        long currentTime = request.getCreatedAt(); // Предполагаем, что это Event Time (timestamp)

        if (lastCountry != null && lastTime != null) {
            long timeDiff = currentTime - lastTime;

            // Проверяем Rule 3: Страна изменилась И разница во времени меньше лимита
            if (!request.getCountry().equals(lastCountry) && timeDiff < maxTimeDifferenceMillis) {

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
                        .rulesTriggered(Collections.singletonList("country_rule"))
                        .build();
                out.collect(response);

                if (fraudDetectedCounter != null) { // Проверка на null (хотя open() гарантирует инициализацию)
                    fraudDetectedCounter.inc();
                }

                // Обновляем состояние (даже если сработало, чтобы зафиксировать новое местоположение)
                lastCountryState.update(request.getCountry());
                lastTimeState.update(currentTime);
                return; // Прекращаем обработку, т.к. сработало
            }
        }

        // Обновляем состояние для следующей транзакции
        lastCountryState.update(request.getCountry());
        lastTimeState.update(currentTime);

        // Если все правила пройдены, помечаем как APPROVED
        TransactionResponse response = TransactionResponse.builder()
                .transactionId(request.getTransactionId())
                .transactionId(request.getTransactionId())
                .accountId(request.getAccountId())
                .amount(request.getAmount())
                .currency(request.getCurrency())
                .country(request.getCountry())
                .merchant(request.getMerchant())
                .createdAt(request.getCreatedAt())
                .source(request.getSource())
                .result("APPROVED")
                .rulesTriggered(Collections.emptyList())
                .build();
        out.collect(response);
    }
}
