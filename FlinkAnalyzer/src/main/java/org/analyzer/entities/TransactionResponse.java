package org.analyzer.entities;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal; // Добавляем
import java.util.List;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class TransactionResponse {
    // Поля из исходного запроса
    @JsonProperty("transactionId")
    private String transactionId;

    @JsonProperty("createdAt")
    private long createdAt;

    @JsonProperty("accountId")
    private Long accountId;

    @JsonProperty("amount")
    private BigDecimal amount;

    @JsonProperty("currency")
    private String currency;

    @JsonProperty("merchant")
    private String merchant;

    @JsonProperty("country")
    private String country;

    @JsonProperty("source")
    private String source;

    // Поля результата обработки Flink
    @JsonProperty("result")
    private String result;

    @JsonProperty("rulesTriggered")
    private List<String> rulesTriggered;
}
