package io.github.winroot33.kafka;

/**
 * Свойства для kafka конфигурации
 *
 * @param bootstrapServers адрес kafka сервера
 * @param topicName        имя топика
 * @param partitionCount   количество партиций
 * @param replicaCount     количество реплик
 * @author Mikhail Vasiliev (winroot123@gmail.com)
 */
public record KafkaAppenderConfigurationProperties(
        String bootstrapServers,
        String topicName,
        Integer partitionCount,
        Integer replicaCount
) {
}