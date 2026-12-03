package org.example.producers;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;

import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutionException;

public class KafkaProducerLogs {

    private static final String TOPIC = "app-logs-topic";
    public static void main(String[] args) throws Exception {


        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:19092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer");
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer");


        Map<String, String> logsToSend = Map.of(
                "INFO", "INFO-app-Ceci est un log info",
                "DEBUG", "DEBUG-app-Ceci est un log debug",
                "ERROR", "ERROR-app-Ceci est un log error"
        );

        try (KafkaProducer<String, String>  producer = new KafkaProducer<>(props)) {
            logsToSend.forEach((level, message) -> sendLog(producer, TOPIC, level, message));
        }
    }
    private static void sendLog(KafkaProducer<String, String> producer, String topic, String key, String value) {
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, value);
        try {
            RecordMetadata metadata = producer.send(record).get();
            System.out.printf("Sent to topic: %s, partition: %d, value: %s%n",
                    metadata.topic(), metadata.partition(), value);
        } catch (InterruptedException | ExecutionException e) {
            Thread.currentThread().interrupt();
            System.err.printf("Erreur lors de l'envoi du log [%s] : %s%n", key, e.getMessage());
        }
    }

}
