package io.github.winroot33.kafkaappenderexample;

import lombok.extern.slf4j.Slf4j;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Тестовый контроллер для проверки логгирования
 *
 * @author Mikhail Vasiliev (winroot123@gmail.com)
 */
@RestController
@Slf4j
public class SimpleController {
    @GetMapping("/test")
    public void loggingTest() {
        log.info("Test info Log level");
        log.error("Test error Log level");
    }

}
