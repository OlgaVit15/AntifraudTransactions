//
//import com.fasterxml.jackson.annotation.JsonProperty;
//import org.example.transactions.TransactionsApplication;
//import org.example.transactions.dto.TransactionRequest;
//import org.example.transactions.dto.TransactionResponse;
//import org.example.transactions.entity.ProcessedTransaction;
//import org.example.transactions.repository.ProcessedTransactionRepository;
//import org.example.transactions.service.KafkaProducerService;
//import org.example.transactions.service.KafkaResponseManager;
//import org.junit.jupiter.api.BeforeEach;
//import org.junit.jupiter.api.Test;
//import org.springframework.beans.factory.annotation.Autowired;
//import org.springframework.beans.factory.annotation.Value;
//import org.springframework.boot.test.context.SpringBootTest;
//import org.springframework.kafka.test.context.EmbeddedKafka;
//import org.springframework.test.annotation.DirtiesContext;
//import org.springframework.test.context.TestPropertySource;
//
//import java.math.BigDecimal;
//import java.time.LocalDateTime;
//import java.util.List;
//import java.util.UUID;
//import java.util.concurrent.CompletableFuture;
//import java.util.concurrent.TimeUnit;
//
//import static org.assertj.core.api.Assertions.assertThat;
//import static org.junit.jupiter.api.Assertions.assertNotNull;
//import static org.junit.jupiter.api.Assertions.assertTrue;
//
//@SpringBootTest(classes = TransactionsApplication.class) // Укажите ваш основной класс Spring Boot приложения
//@DirtiesContext // Перезагружает контекст между тестами, полезно для Kafka тестов
//@EmbeddedKafka(partitions = 1, topics = {"${kafka.topic.request}", "${kafka.topic.response}"})
//@TestPropertySource(properties = {
//        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
//        "kafka.topic.request=transaction-request-topic", // Переопределяем топики для теста
//        "kafka.topic.response=transaction-response-topic",
//        "spring.datasource.url=jdbc:h2:mem:testdb;DB_CLOSE_DELAY=-1;DB_CLOSE_ON_EXIT=FALSE" // Для H2 в тестах
//})
//public class KafkaTransactionFlowIntegrationTest {
//
//    @Autowired
//    private KafkaProducerService kafkaProducerService;
//
//    @Autowired
//    private KafkaResponseManager kafkaResponseManager;
//
//    @Autowired
//    private ProcessedTransactionRepository processedTransactionRepository; // Для проверки сохранения в БД
//
//    @Value("${kafka.topic.request}")
//    private String requestTopic;
//
//    @Value("${kafka.topic.response}")
//    private String responseTopic;
//
//    @BeforeEach
//    void setUp() {
//        // Очистка репозитория перед каждым тестом, если это необходимо
//        processedTransactionRepository.deleteAll();
//    }
//
//    long accountId = 1001;
//    @Test
//    void testEndToEndKafkaTransactionFlow() throws Exception {
//        // 1. Создаем тестовый запрос
//        String transactionId = UUID.randomUUID().toString();
//        TransactionRequest request = TransactionRequest.builder()
//                .transactionId(transactionId)
//                .amount(new BigDecimal("123.45"))
//                .accountId(accountId)
//                .country("USA")
//                .merchant("TestMerchant")
//                .createdAt(LocalDateTime.now())
//                .build();
//
//        // 2. Регистрируем CompletableFuture для получения ответа
//        CompletableFuture<TransactionResponse> futureResponse = kafkaResponseManager.registerWaitingResponse(transactionId);
//
//        // 3. Отправляем запрос через KafkaProducerService
//        kafkaProducerService.sendTransactionRequest(request);
//
//        // 4. Ожидаем ответа (максимум 10 секунд)
//        // Если KafkaTransactionListener успешно обработает запрос и отправит ответ,
//        // а KafkaResponseListener получит его, то futureResponse будет завершен.
//        TransactionResponse actualResponse = futureResponse.get(10, TimeUnit.SECONDS); // Увеличьте таймаут, если нужно
//
//        // 5. Проверяем полученный ответ
//        assertNotNull(actualResponse);
//        assertThat(actualResponse.getTransactionId()).isEqualTo(transactionId);
//        assertThat(actualResponse.getAccountId()).isEqualTo(request.getAccountId()); // Предполагаем, что account из request = accountId в response
//        assertThat(actualResponse.getResult()).isIn("APPROVED", "FRAUD", "PENDING"); // Проверяем, что результат один из ожидаемых
//
//        // 6. Проверяем, что данные сохранились в БД
//        // Даем немного времени Kafka-слушателю на сохранение, если оно асинхронное
//        Thread.sleep(500); // Небольшая задержка
//
////        List<ProcessedTransaction> savedTransactions = processedTransactionRepository.findByTransactionId(transactionId);
////        assertThat(savedTransactions).hasSize(1);
////        ProcessedTransaction savedTransaction = savedTransactions.get(0);
//
////        assertThat(savedTransaction.getTransactionId()).isEqualTo(transactionId);
////        assertThat(savedTransaction.getAmount()).isEqualTo(request.getAmount());
////        assertThat(savedTransaction.getResult()).isEqualTo(actualResponse.getResult());
////        assertThat(savedTransaction.getRulesTriggered()).isEqualTo(actualResponse.getRulesTriggered());
//    }
//
//    // Пример теста с негативным сценарием или специфическим условием
//    @Test
//    void testHighAmountFraudScenario() throws Exception {
//        String transactionId = UUID.randomUUID().toString();
//        TransactionRequest request = TransactionRequest.builder()
//                .transactionId(transactionId)
//                .amount(new BigDecimal("6000.00")) // Сумма, которая может вызвать FRAUD
//                .accountId(accountId)
//                .country("DEU")
//                .merchant("HighValueStore")
//                .createdAt(LocalDateTime.now())
//                .build();
//
//        CompletableFuture<TransactionResponse> futureResponse = kafkaResponseManager.registerWaitingResponse(transactionId);
//        kafkaProducerService.sendTransactionRequest(request);
//        TransactionResponse actualResponse = futureResponse.get(10, TimeUnit.SECONDS);
//
//        assertNotNull(actualResponse);
//        assertThat(actualResponse.getTransactionId()).isEqualTo(transactionId);
//        // Поскольку KafkaTransactionListener имеет рандом, мы не можем гарантировать FRAUD,
//        // но можем проверить, что правила сработали, если результат FRAUD.
//        if ("FRAUD".equals(actualResponse.getResult())) {
//            assertThat(actualResponse.getRulesTriggered()).contains("high_amount");
//        }
//    }
//}
