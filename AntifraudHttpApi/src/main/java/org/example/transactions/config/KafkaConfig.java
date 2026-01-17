package org.example.transactions.config;

import org.example.transactions.dto.TransactionRequest;
import org.example.transactions.dto.TransactionResponse;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;
import org.springframework.kafka.requestreply.ReplyingKafkaTemplate;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerializer;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

@Configuration
@EnableKafka
public class KafkaConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${kafka.topic.request}")
    private String requestTopic;

    @Value("${kafka.topic.response}")
    private String responseTopic;

    @Value("${kafka.consumer.group-id}")
    private String groupId;

    // --- Producer Configuration ---
    @Bean
    public ProducerFactory<String, TransactionRequest> producerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        return new DefaultKafkaProducerFactory<>(props);
    }

    @Bean
    public KafkaTemplate<String, TransactionRequest> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }

    // --- Consumer Configuration for Reply ---
    @Bean
    public ConsumerFactory<String, TransactionResponse> replyConsumerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId + "-reply"); // Отдельная группа для ответов
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        props.put(JsonDeserializer.TRUSTED_PACKAGES, "*"); // Доверяем всем пакетам для десериализации JSON
        props.put(JsonDeserializer.VALUE_DEFAULT_TYPE, TransactionResponse.class); // Указываем тип для десериализации
        return new DefaultKafkaConsumerFactory<>(props);
    }

    // --- ReplyingKafkaTemplate Configuration ---
    @Bean
    public KafkaMessageListenerContainer<String, TransactionResponse> replyContainer(
            ConsumerFactory<String, TransactionResponse> replyConsumerFactory) {
        ContainerProperties containerProperties = new ContainerProperties(responseTopic);
        containerProperties.setGroupId(groupId + "-reply"); // Важно, чтобы группа была той же, что и у consumerFactory
        return new KafkaMessageListenerContainer<>(replyConsumerFactory, containerProperties);
    }

    @Bean
    public ReplyingKafkaTemplate<String, TransactionRequest, TransactionResponse> replyingKafkaTemplate(
            ProducerFactory<String, TransactionRequest> producerFactory,
            KafkaMessageListenerContainer<String, TransactionResponse> replyContainer) {
        ReplyingKafkaTemplate<String, TransactionRequest, TransactionResponse> template =
                new ReplyingKafkaTemplate<>(producerFactory, replyContainer);
        template.setDefaultReplyTimeout(Duration.ofSeconds(10)); // Таймаут для ответа
        return template;
    }

    // --- Consumer Configuration for Request Listener (для имитации внешнего сервиса) ---
    @Bean
    public ConsumerFactory<String, TransactionResponse> responseConsumerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId + "-request-listener"); // Отдельная группа для запросов
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        props.put(JsonDeserializer.TRUSTED_PACKAGES, "*");
        props.put(JsonDeserializer.VALUE_DEFAULT_TYPE, TransactionResponse.class);
        return new DefaultKafkaConsumerFactory<>(props);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, TransactionResponse> responseKafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, TransactionResponse> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(responseConsumerFactory());
        factory.setReplyTemplate(kafkaTemplate()); // Необходимо для отправки ответов из слушателя
        return factory;
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, TransactionResponse> KafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, TransactionResponse> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(responseConsumerFactory());
        factory.setReplyTemplate(kafkaTemplate()); // Необходимо для отправки ответов из слушателя
        return factory;
    }

    // --- Kafka Topics Creation ---
    @Bean
    public NewTopic requestTopic() {
        return new NewTopic(requestTopic, 1, (short) 1); // 1 партиция, 1 реплика
    }

    @Bean
    public NewTopic responseTopic() {
        return new NewTopic(responseTopic, 1, (short) 1); // 1 партиция, 1 реплика
    }
}
