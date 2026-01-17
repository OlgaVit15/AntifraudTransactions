package org.example.entity;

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
    private Long accountId;

    private BigDecimal amount;
    private String currency;
    private String merchant;
    private String country;
    private String source;
}
