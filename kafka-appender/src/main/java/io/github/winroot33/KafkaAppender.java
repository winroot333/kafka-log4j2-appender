package io.github.winroot33;

import io.github.winroot33.kafka.KafkaAppenderConfigurationProperties;
import io.github.winroot33.kafka.KafkaLoggingProducer;
import io.github.winroot33.kafka.KafkaTopicManager;
import org.apache.logging.log4j.core.*;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.apache.logging.log4j.core.config.plugins.Plugin;
import org.apache.logging.log4j.core.config.plugins.PluginAttribute;
import org.apache.logging.log4j.core.config.plugins.PluginElement;
import org.apache.logging.log4j.core.config.plugins.PluginFactory;
import org.apache.logging.log4j.status.StatusLogger;

import java.io.Serializable;

/**
 * Реализация Appender для log4j2
 *
 * @author Mikhail Vasiliev (winroot123@gmail.com)
 */
@Plugin(
        name = "KafkaAppender",
        category = Core.CATEGORY_NAME,
        elementType = Appender.ELEMENT_TYPE
)

public class KafkaAppender extends AbstractAppender {
    private static final StatusLogger LOGGER = StatusLogger.getLogger();
    private final KafkaAppenderConfigurationProperties kafkaConfig;
    private KafkaLoggingProducer kafkaLoggingProducer;

    protected KafkaAppender(
            String name,
            Filter filter,
            Layout<? extends Serializable> layout,
            boolean ignoreExceptions,
            Property[] properties,
            KafkaAppenderConfigurationProperties kafkaConfig
    ) {
        super(name, filter, layout, ignoreExceptions, properties);
        this.kafkaConfig = kafkaConfig;
    }

    /**
     * Создания Appender с параметрами из xml конфига
     *
     * @param name             имя аппендера
     * @param filter           фильтр
     * @param layout           формат сообщения
     * @param bootstrapServers адреса kafka серверов
     * @param topicName        имя топика
     * @param partitionCount   количество партиций
     * @param replicaCount     количество реплик
     */
    @PluginFactory
    public static KafkaAppender createAppender(
            @PluginAttribute("name") String name,
            @PluginElement("Filter") Filter filter,
            @PluginElement("Layout") Layout<? extends Serializable> layout,
            @PluginAttribute("bootstrapServers") String bootstrapServers,
            @PluginAttribute("topicName") String topicName,
            @PluginAttribute(value = "partitionCount", defaultInt = 1) int partitionCount,
            @PluginAttribute(value = "replicaCount", defaultInt = 1) int replicaCount

    ) {
        KafkaAppenderConfigurationProperties kafkaConfig = new KafkaAppenderConfigurationProperties(
                bootstrapServers,
                topicName,
                partitionCount,
                replicaCount
        );

        return new KafkaAppender(name,
                filter,
                layout,
                false,
                null,
                kafkaConfig
        );
    }

    /**
     * Запуск kafka  продюсера
     */
    @Override
    public void start() {
        super.start();

        KafkaTopicManager kafkaTopicManager = new KafkaTopicManager(kafkaConfig);
        kafkaTopicManager.createTopicIfNotExists();

        kafkaLoggingProducer = new KafkaLoggingProducer(kafkaConfig);
        kafkaLoggingProducer.init();
    }

    /**
     * Остановка kafka продюсера
     */
    @Override
    public void stop() {
        super.stop();
        if (kafkaLoggingProducer != null) {
            kafkaLoggingProducer.close();
        }
    }

    /**
     * Добавление Kafka eventa
     *
     * @param event The LogEvent.
     */
    @Override
    public void append(LogEvent event) {
        if (kafkaLoggingProducer == null) {
            LOGGER.error("No Kafka producer available to send log");
            return;
        }
        String message = getLayout().toSerializable(event).toString();
        kafkaLoggingProducer.send(message);
    }
}
