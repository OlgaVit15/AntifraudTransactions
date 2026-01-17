package org.example;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.javafaker.Faker;
import org.example.entity.TransactionRequest;
import org.springframework.stereotype.Component;

import java.io.BufferedWriter;
import java.io.FileWriter;
import java.io.IOException;
import java.io.PrintWriter;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Component
public class DataGenerator {

    private final Faker faker = new Faker();
    private final ObjectMapper objectMapper = new ObjectMapper(); // Для сериализации в JSON

    private final List<String> currencies = List.of("RUB", "USD", "EUR");

    public TransactionRequest generateTransactions(long accountId, long createdAtTimestamp, String country) {
        // 2. Генерируем данные для объекта
        String transactionId = UUID.randomUUID().toString().replace("-", "").substring(0, 25);

        BigDecimal amount = BigDecimal.valueOf(faker.number().randomDouble(2, 0, 100000));

        return TransactionRequest.builder()
                .transactionId(transactionId)
                .createdAt(createdAtTimestamp)
                .accountId(accountId)
                .amount(amount)
                .currency(faker.options().nextElement(currencies))
                .merchant(faker.company().name())
                .country(country)
                .source("kafka")
                .build();
    }

    public String generateJsonTransactions(long accountId, String country){
        long createdAtTimestamp = Instant.now().toEpochMilli();
        TransactionRequest transactionObject = generateTransactions(accountId, createdAtTimestamp, country);
        try {
            return objectMapper.writeValueAsString(transactionObject);
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Ошибка при сериализации транзакции в JSON", e);
        }
    }

    public List<Long> generateAccountIds(int count) {
        List<Long> ids = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            // Генерируем случайный Long для accountId
            ids.add((long) faker.number().numberBetween(10000, 1000000));
        }
        return ids;
    }

    public void exportTransactionsToCsv(String filePath, List<Long> accountIds, int totalCount) {
        System.out.println("Начало генерации CSV...");

        try (PrintWriter writer = new PrintWriter(new BufferedWriter(new FileWriter(filePath)))) {
            // 1. Заголовок CSV
            writer.println("transactionId;createdAt;accountId;amount;currency;merchant;country;source;loaded_dttm");
            int count = 0;
            long accountId = 0;
            String country = "";
            List<String> countries = List.of("RU", "US", "CA");
            Random random = new Random();

            // 2. Генерация строк
            for (int i = 0; i < totalCount; i++) {
                if (count < 10) {
                    accountId = accountIds.get(random.nextInt(accountIds.size()));
                    country = faker.options().nextElement(countries);
                } else if (count == 14){
                    accountId = accountIds.get(random.nextInt(accountIds.size()));
                } else {
                    count = 0;
                }
                LocalDateTime pastDate = faker.date().past(30, TimeUnit.DAYS)
                        .toInstant()
                        .atZone(ZoneOffset.UTC)
                        .toLocalDateTime();
                long createdAtTimestamp = pastDate.toInstant(ZoneOffset.UTC).toEpochMilli();
                TransactionRequest tr = generateTransactions(accountId, createdAtTimestamp, country);
                tr.setSource("csv");
                Long loaded_dttm = Instant.now().toEpochMilli();
                // Формируем строку CSV
                String csvLine = String.format("%s;%d;%d;%.2f;%s;%s;%s;%s;%d",
                        tr.getTransactionId(),
                        tr.getCreatedAt(),
                        tr.getAccountId(),
                        tr.getAmount(),
                        tr.getCurrency(),
                        tr.getMerchant(),
                        tr.getCountry(),
                        tr.getSource(),
                        loaded_dttm
                );
                writer.println(csvLine);
                count++;

                // Печать прогресса раз в 50к строк
                if (i % 50000 == 0 && i > 0) {
                    System.out.println("Сгенерировано " + i + " строк...");
                }
            }
            System.out.println("CSV файл успешно создан: " + filePath);

        } catch (IOException e) {
            System.err.println("Ошибка при записи CSV: " + e.getMessage());
        }
    }
}
