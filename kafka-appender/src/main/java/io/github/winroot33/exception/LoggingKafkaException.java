package io.github.winroot33.exception;

/**
 * Исключение при ошибках с Kafka
 *
 * @author Mikhail Vasiliev (winroot123@gmail.com)
 */
public class LoggingKafkaException extends RuntimeException {
    public LoggingKafkaException(String message) {
        super(message);
    }
}
