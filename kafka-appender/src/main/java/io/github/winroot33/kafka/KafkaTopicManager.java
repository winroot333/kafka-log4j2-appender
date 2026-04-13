package io.github.winroot33.kafka;

import io.github.winroot33.exception.LoggingKafkaException;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.logging.log4j.status.StatusLogger;

import java.util.Collections;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;

/**
 * Класс для управления топиками логгера
 */
public class KafkaTopicManager {
    private static final StatusLogger LOGGER = StatusLogger.getLogger();

    private final KafkaAppenderConfigurationProperties kafkaConfig;

    public KafkaTopicManager(KafkaAppenderConfigurationProperties kafkaConfig) {
        this.kafkaConfig = kafkaConfig;
    }

    /**
     * Создает топик для логгера, если он еще не существует
     */
    public void createTopicIfNotExists() {
        Properties adminProps = new Properties();
        adminProps.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaConfig.bootstrapServers());
        try (AdminClient adminClient = AdminClient.create(adminProps)) {
            if (!topicExists(adminClient, kafkaConfig.topicName())) {
                createTopic(
                        adminClient,
                        kafkaConfig.topicName(),
                        kafkaConfig.partitionCount(),
                        kafkaConfig.replicaCount().shortValue()
                );
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new LoggingKafkaException("Failed to create logging topic: " + kafkaConfig.topicName());
        } catch (Exception e) {
            throw new LoggingKafkaException("Failed to create logging topic: " + kafkaConfig.topicName());
        }
    }

    /**
     * Создание топика
     * @param adminClient KafkaAdminClient для управления топиками
     * @param topicName имя топика
     * @param partitions количество партиций
     * @param replicas количество реплик
     */
    private void createTopic(AdminClient adminClient, String topicName, int partitions, short replicas)
            throws ExecutionException, InterruptedException {
        NewTopic newTopic = new NewTopic(topicName, partitions, replicas);
        adminClient.createTopics(Collections.singleton(newTopic)).all().get();
        LOGGER.info("Topic '{}' created with {} partitions and {} replicas",
                topicName, partitions, replicas);
    }

    /**
     * Проверка существует ли топик
     * @param adminClient KafkaAdminClient для управления топиками
     * @param topicName имя топика
     * @return true - существует, false - нет
     */
    private boolean topicExists(AdminClient adminClient, String topicName) throws ExecutionException, InterruptedException {
        Set<String> topics = adminClient.listTopics().names().get();
        return topics.contains(topicName);
    }

}
