//package org.example.transactions.entity;
//
//import com.fasterxml.jackson.annotation.JsonProperty;
//import jakarta.persistence.*;
//import lombok.AllArgsConstructor;
//import lombok.Builder;
//import lombok.Data;
//import lombok.NoArgsConstructor;
//import java.math.BigDecimal;
//import java.time.LocalDateTime;
//import java.util.List;
//
//@Entity
//@Table(name = "processed_transactions")
//@Data
//@NoArgsConstructor
//@AllArgsConstructor
//@Builder
//public class ProcessedTransaction {
//    @Id
//    @GeneratedValue(strategy = GenerationType.IDENTITY)
//    private Long id; // Первичный ключ для JPA
//
//    @Column(name = "transaction_id")
//    private String transactionId;
//
//    @Column(name="created_at")
//    private int createdAt;
//
//    @Column(name="account_id")
//    private Long accountId;
//
//    private BigDecimal amount;
//    private String country;
//    private String merchant;
//
////    // Поля результата обработки Flink
////    @Column(name="result")
////    private String result;
////
////    @Column(name="rules_triggered")
////    private List<String> rulesTriggered;
//
//    // Можно добавить дополнительные поля, например, время обработки, статус и т.д.
//    // @Column(name = "processed_at")
//    // private LocalDateTime processedAt;
//}
package org.example.transactions.entity;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.LocalDateTime;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class ProcessedTransaction {
    @JsonProperty("transaction_id")
    private String transaction_id;
    @JsonProperty("created_at")
    private long created_at_dttm;
    @JsonProperty("account_id")
    private long account_id;
    @JsonProperty("amount")
    private BigDecimal amount;
    @JsonProperty("currency")
    private String currency;
    @JsonProperty("merchant")
    private String merchant;
    @JsonProperty("country")
    String country;
    @JsonProperty("source")
    String source;
    @JsonProperty("kafka_loaded_dttm")
    LocalDateTime kafka_loaded_dttm;
    @JsonProperty("result")
    String result;
    @JsonProperty("rules_triggered")
    String rules_triggered;
}
