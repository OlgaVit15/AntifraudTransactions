package org.example;

import java.util.Properties;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;

class DemoProducerCallback implements Callback {
    public void onCompletion(RecordMetadata metadata, Exception exception) {
        if (exception != null) {
            System.err.println("Error while producing message to topic :" + metadata.topic());
            exception.printStackTrace();
        } else {
            System.out.println("Message sent successfully to topic " + metadata.topic() + " partition " + metadata.partition() + " with offset " + metadata.offset());
        }
    }
}


public class TransactionProducer {

    Producer<String, String> producer;

    public TransactionProducer() {
    }

    public void send(String key, String value, String type) {
        Properties KafkaProps = new Properties();
        KafkaProps.put("bootstrap.servers", "host.docker.internal:9092");
        KafkaProps.put("key.serializer", StringSerializer.class.getName());
        KafkaProps.put("value.serializer", StringSerializer.class.getName());
        KafkaProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        KafkaProps.put("acks", "1");

        this.producer = new KafkaProducer<>(KafkaProps);;

        System.out.println("Received message: " + value);
        String topic = "transaction-request-topic";

        ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, value);;

        try {
            producer.send(record, new DemoProducerCallback());
        } catch (Exception e){
            e.printStackTrace();
        }
    }

    // Важно: метод для закрытия Producer
    public void close() {
        if (producer != null) {
            producer.flush(); // Убедиться, что все буферизованные сообщения отправлены
            producer.close();
            System.out.println("TransactionProducer closed.");
        }
    }

//    public static void main(String[] args) throws Exception {
//        kproducer();
//    }
}