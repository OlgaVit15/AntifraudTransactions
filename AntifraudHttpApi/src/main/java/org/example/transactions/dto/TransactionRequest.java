package org.example.transactions.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.*;
import java.math.BigDecimal;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class TransactionRequest {
    @JsonProperty("transactionId")
    private String transactionId;

    @JsonProperty("createdAt")
    private long createdAt; // Unix Timestamp (seconds)

    @JsonProperty("accountId")
    private long accountId;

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
}
