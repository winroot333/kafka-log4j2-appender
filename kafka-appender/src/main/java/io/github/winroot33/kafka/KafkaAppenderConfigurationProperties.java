package io.github.winroot33.kafka;


public record KafkaAppenderConfigurationProperties(
        String bootstrapServers,
        String topicName,
        Integer partitionCount,
        Integer replicaCount
) {

}