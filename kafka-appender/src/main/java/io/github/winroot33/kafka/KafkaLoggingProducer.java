package io.github.winroot33.kafka;

import io.github.winroot33.exception.LoggingKafkaException;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.logging.log4j.status.StatusLogger;

import java.util.Properties;
import java.util.concurrent.ExecutionException;

/**
 * Класс для создания продюсера отправки кафка логов
 *
 * @author Mikhail Vasiliev (winroot123@gmail.com)
 */
public class KafkaLoggingProducer {
    private static final StatusLogger LOGGER = StatusLogger.getLogger();
    private final KafkaAppenderConfigurationProperties kafkaConfig;
    private KafkaProducer<String, String> producer;


    public KafkaLoggingProducer(KafkaAppenderConfigurationProperties kafkaConfig) {
        this.kafkaConfig = kafkaConfig;
    }

    /**
     * Инициализация Kafka продюсера
     */
    public void init() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaConfig.bootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);

        producer = new KafkaProducer<>(props);
    }

    /**
     * Закрытие Kafka продюсера
     */
    public void close() {
        if (producer != null) {
            producer.flush();
            producer.close();
        }
    }

    /**
     * Отправка сообщения в Kafka
     *
     * @param message сообщение для отправки
     */
    public void send(String message) {
        try {
            ProducerRecord<String, String> producerRecord = new ProducerRecord<>(
                    kafkaConfig.topicName(),
                    null,
                    message
            );

            RecordMetadata metadata = producer.send(producerRecord).get();
            LOGGER.info("Kafka log sent: offset={}, partition={}",
                    metadata.offset(), metadata.partition());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new LoggingKafkaException("Failed to send Kafka logs: " + e.getMessage());
        } catch (ExecutionException e) {
            throw new LoggingKafkaException("Failed to send Kafka logs: " + e.getMessage());
        }
    }
}
