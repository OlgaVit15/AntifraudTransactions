package org.analyzer;
import org.analyzer.entities.TransactionRequest;
import org.analyzer.entities.TransactionResponse;
import org.analyzer.processors.Rule1HighAmountProcessor;
import org.analyzer.processors.Rule2VelocityProcessor;
import org.analyzer.processors.Rule3CountryProcessor;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.formats.json.JsonDeserializationSchema;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.OutputTag;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;

public class Main {
    public static class JsonTransactionResponseSerializer implements SerializationSchema<TransactionResponse> {
        private static final ObjectMapper objectMapper = new ObjectMapper();

        static {
            objectMapper.registerModule(new JavaTimeModule());
        }

        @Override
        public byte[] serialize(TransactionResponse element) {
            try {
                return objectMapper.writeValueAsBytes(element);
            } catch (Exception e) {
                // Обработка ошибок сериализации
                System.err.println("Error serializing TransactionResponse: " + e.getMessage());
                return new byte[0];
            }
        }
    }

    private static final OutputTag<TransactionRequest> PASSED_RULE_1_TAG =
            new OutputTag<TransactionRequest>("passed-rule-1"){};
    private static final OutputTag<TransactionRequest> PASSED_RULE_2_TAG =
            new OutputTag<TransactionRequest>("passed-rule-2"){}; // Для Rule 3

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1); // Устанавливаем параллелизм по умолчанию
        env.enableCheckpointing(5000); // Каждые 5 секунд
        env.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setCheckpointStorage("file:///opt/flink/checkpoints"); // Или HDFS/S3
        env.getCheckpointConfig().setExternalizedCheckpointCleanup(CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION); // Сохранять при отмене
        env.getCheckpointConfig().setFailOnCheckpointingErrors(false);

        String brokers = "host.docker.internal:9092";
        String requestTopic = "transaction-request-topic";
        String responseTopic = "transaction-response-topic";
        String groupId = "flink-transaction-analyzer-group";

        KafkaSource<TransactionRequest> source = KafkaSource.<TransactionRequest>builder()
                .setBootstrapServers(brokers)
                .setTopics(requestTopic)
                .setGroupId(groupId)
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new JsonDeserializationSchema<>(TransactionRequest.class))
                .build();

        WatermarkStrategy<TransactionRequest> watermarkStrategy = WatermarkStrategy
                .<TransactionRequest>forBoundedOutOfOrderness(Duration.ofSeconds(5)) // Допустимое опоздание 5 сек
                .withTimestampAssigner((request, timestamp) -> request.getCreatedAt()); // Используем поле createdAt

        DataStream<TransactionRequest> requestStream = env.fromSource(source,
                watermarkStrategy,
                "Kafka Transaction Request Source");

        SingleOutputStreamOperator<TransactionResponse> rule1Output = requestStream
                .process(new Rule1HighAmountProcessor(new BigDecimal("90000")))
                .name("Rule 1 High Amount Check");

        DataStream<TransactionRequest> passedRule1Stream =
                rule1Output.getSideOutput(PASSED_RULE_1_TAG);

        DataStream<TransactionResponse> fraudResponses = rule1Output;


        KeyedStream<TransactionRequest, Long> keyedStream = passedRule1Stream
                .keyBy(TransactionRequest::getAccountId);

        SingleOutputStreamOperator<TransactionResponse> rule2Output = keyedStream
                .process(new Rule2VelocityProcessor(3, 60000L)) // 3 транзакции за 1 минуту
                .name("Rule 2 Velocity Check");

        DataStream<TransactionRequest> passedRule2Stream =
                rule2Output.getSideOutput(PASSED_RULE_2_TAG);

        fraudResponses = fraudResponses.union(rule2Output);

        KeyedStream<TransactionRequest, Long> keyedStream2 = passedRule2Stream
                .keyBy(TransactionRequest::getAccountId);
        SingleOutputStreamOperator<TransactionResponse> rule3Output = keyedStream2
                .process(new Rule3CountryProcessor(60000L))
                .name("Rule 3 Country Check");

        // Объединяем все потоки ответов (FRAUD от Rule 1, FRAUD от Rule 2, APPROVED/FRAUD от Rule 3)
        DataStream<TransactionResponse> allResponses = fraudResponses.union(rule3Output);

        allResponses.print("Sending Response");

        KafkaSink<TransactionResponse> sink = KafkaSink.<TransactionResponse>builder()
                .setBootstrapServers(brokers)
                .setRecordSerializer(new KafkaRecordSerializationSchema<TransactionResponse>() {

                    // Jackson ObjectMapper — стандарт для работы с JSON во Flink
                    private transient ObjectMapper objectMapper;

                    @Override
                    public void open(SerializationSchema.InitializationContext context, KafkaSinkContext sinkContext) {
                        // Инициализируем здесь, так как ObjectMapper не сериализуем
                        objectMapper = new ObjectMapper();
                    }

                    @Override
                    public ProducerRecord<byte[], byte[]> serialize(
                            TransactionResponse element,
                            KafkaSinkContext context,
                            Long timestamp) {

                        try {
                            // Превращаем объект в JSON байты
                            byte[] value = objectMapper.writeValueAsBytes(element);
                            byte[] key = element.getTransactionId().getBytes(StandardCharsets.UTF_8);

                            return new ProducerRecord<>(
                                    responseTopic,
                                    null,                  // partition
                                    System.currentTimeMillis(), // ТЕКУЩЕЕ ВРЕМЯ брокера/TM
                                    key,
                                    value
                            );
                        } catch (Exception e) {
                            throw new RuntimeException("Ошибка при сериализации в JSON", e);
                        }
                    }
                })
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE) // Гарантия доставки
                .build();
        // Запись в Kafka
        allResponses.sinkTo(sink).name("Kafka Transaction Response Sink");

        env.execute("Fraud Detection Pipeline");
    }
}

