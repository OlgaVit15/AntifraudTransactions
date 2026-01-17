package org.example.scheduler;

import com.github.javafaker.Faker;
import org.example.DataGenerator;
import org.example.service.WebSocketNotificationService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import java.util.List;
import java.util.Random;

//@Service
//public class DataGeneratorScheduler {
//
//    @Autowired
//    private DataGenerator dataGenerator;
//
//    @Autowired
//    private WebSocketNotificationService webSocketNotificationService;
//
//    private final Faker faker = new Faker();
//    private List<Long> currentAccountIds;
//    private int count = 0;
//    long accountId;
//    private final List<String> countries = List.of("RU", "US", "CA");
//    private String country;
//    private final Random random = new Random();
//
//    @Scheduled(fixedRate = 5000)
//    public void generateDataPeriodically() {
//        System.out.println("--- Запуск генерации данных по расписанию ---");
//        if (this.currentAccountIds == null || this.currentAccountIds.isEmpty()) {
//            this.currentAccountIds = this.dataGenerator.generateAccountIds(100000);
//        }
//
//        if (count < 10) {
//            accountId = this.currentAccountIds.get(random.nextInt(this.currentAccountIds.size()));
//            country = faker.options().nextElement(countries);
//        } else if (count == 16){
//            accountId = this.currentAccountIds.get(random.nextInt(this.currentAccountIds.size()));
//        } else {
//            count = 0;
//        }
//
//        String generatedTransaction = dataGenerator.generateJsonTransactions(this.accountId, country);
//        webSocketNotificationService.sendToAllClients("transactions-update", generatedTransaction);
//
//        System.out.println("--- Генерация данных завершена ---");
//        this.count++;
//    }
//}
@Service
public class DataGeneratorScheduler {

    @Autowired
    private DataGenerator dataGenerator;

    @Autowired
    private WebSocketNotificationService webSocketNotificationService;

    private final Faker faker = new Faker();
    private List<Long> currentAccountIds;

    // Поля для хранения состояния между вызовами метода
    private int step = 0;
    private long lockedAccountId;
    private String lockedCountry;

    private final List<String> countries = List.of("RU", "US", "CA");
    private final Random random = new Random();

    @Scheduled(fixedRate = 7000) // Поставил 1 сек для наглядности
    public void generateDataPeriodically() {
        if (this.currentAccountIds == null || this.currentAccountIds.isEmpty()) {
            this.currentAccountIds = this.dataGenerator.generateAccountIds(1000);
        }

        long accountIdToUse;
        String countryToUse;

        // Определяем логику в зависимости от текущего шага цикла (всего 17 шагов)
        if (step < 10) {
            // --- ФАЗА 1: Обычные транзакции ---
            accountIdToUse = this.currentAccountIds.get(random.nextInt(this.currentAccountIds.size()));
            countryToUse = faker.options().nextElement(countries);
        }
        else if (step == 10) {
            // --- ФАЗА 2: Начало блока из 6 одинаковых ---
            // Фиксируем ID и страну на будущее
            this.lockedAccountId = this.currentAccountIds.get(random.nextInt(this.currentAccountIds.size()));
            this.lockedCountry = faker.options().nextElement(countries);

            accountIdToUse = this.lockedAccountId;
            countryToUse = this.lockedCountry;
        }
        else if (step > 10 && step < 16) {
            // Продолжаем использовать те же зафиксированные данные
            accountIdToUse = this.lockedAccountId;
            countryToUse = this.lockedCountry;
        }
        else {
            // --- ФАЗА 3: Последний шаг (step == 16) ---
            // Тот же ID, но меняем страну на отличную от lockedCountry
            accountIdToUse = this.lockedAccountId;

            String newCountry;
            do {
                newCountry = faker.options().nextElement(countries);
            } while (newCountry.equals(this.lockedCountry)); // Гарантируем, что страна сменилась

            countryToUse = newCountry;
        }

        // Генерация и отправка
        String generatedTransaction = dataGenerator.generateJsonTransactions(accountIdToUse, countryToUse);
        webSocketNotificationService.sendToAllClients("transactions-update", generatedTransaction);

        System.out.println("Step: " + step + " | Account: " + accountIdToUse + " | Country: " + countryToUse);

        // Инкремент шага и сброс цикла
        step++;
        if (step > 16) {
            step = 0;
        }
    }
}

