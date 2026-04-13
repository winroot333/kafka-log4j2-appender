package io.github.winroot33.kafka;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.github.winroot33.exception.LoggingKafkaException;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.logging.log4j.status.StatusLogger;

import java.util.Properties;
import java.util.concurrent.ExecutionException;


public class KafkaLoggingProducer {
    private static final StatusLogger LOGGER = StatusLogger.getLogger();
    private final KafkaAppenderConfigurationProperties kafkaConfig;
    private KafkaProducer<String, String> producer;
    private ObjectMapper objectMapper;


    public KafkaLoggingProducer(KafkaAppenderConfigurationProperties kafkaConfig) {
        this.kafkaConfig = kafkaConfig;
    }

    public void init() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaConfig.bootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);

        producer = new KafkaProducer<>(props);

        objectMapper = new ObjectMapper();
        objectMapper.registerModule(new JavaTimeModule());
    }

    public void close() {
        if (producer != null) {
            producer.flush();
            producer.close();
        }
    }


    public void send(String message) {
        try {
//            String json = objectMapper.writeValueAsString(dto);
            String json = objectMapper.writeValueAsString(message);
            //todo этот json переделать

            ProducerRecord<String, String> producerRecord = new ProducerRecord<>(
                    kafkaConfig.topicName(),
                    null,
                    json
            );

            RecordMetadata metadata = producer.send(producerRecord).get();
            LOGGER.info("Kafka log sent: offset={}, partition={}",
                    metadata.offset(), metadata.partition());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new LoggingKafkaException("Failed to send Kafka logs: " + e.getMessage());
        } catch (ExecutionException e) {
            throw new LoggingKafkaException("Failed to send Kafka logs: " + e.getMessage());
        } catch (JsonProcessingException e) {
            throw new LoggingKafkaException("Failed to send Kafka logs, serialization error");
        }
    }
}
