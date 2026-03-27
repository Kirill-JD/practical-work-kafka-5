package ru.ycan.kafka.impl;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import ru.ycan.kafka.MessageConsumer;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

@Slf4j
@RequiredArgsConstructor
public class MessageConsumerImpl implements MessageConsumer {
    private final String topic;
    private final String groupId;

    @Override
    public void startReadMessages() {
        var props = getConsumerProperties();
        try (var consumer = new KafkaConsumer<String, String>(props)) {
            // Подписка на топик
            consumer.subscribe(Collections.singletonList(topic));
            // Чтение сообщений в бесконечном цикле
            while (true) {
                try {
                    // Получение сообщений
                    var records = consumer.poll(Duration.ofMillis(100));
                    for (var record : records) {
                        log.info("Получено сообщение из топика '{}': partition = {}, offset = {}, key = '{}', value = '{}'",
                                 record.topic(), record.partition(), record.offset(), record.key(), record.value());
                    }
                } catch (Exception e) {
                    log.error("Не удалось вычитать сообщение", e);
                }
            }
        }
    }

    private Properties getConsumerProperties() {
        Properties props = new Properties();
        // Адреса брокеров Kafka
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, getBootstrapServers());
        // Уникальный идентификатор группы
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        // Десериализация ключа
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        // Десериализация значения
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        // Начало чтения с самого начала
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        // Автоматический коммит смещений
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
        // Время ожидания активности от консьюмера
        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, "6000");
        return props;
    }

    /**
     * Метод для получения адресов брокеров из docker compose или дефолтных при локальном прогоне.
     *
     * @return строку с адресами брокеров
     */
    public static String getBootstrapServers() {
        String servers = System.getenv("KAFKA_BOOTSTRAP_SERVERS");
        return servers != null && !servers.isEmpty() ? servers
                                                     : "localhost:9092,localhost:9093,localhost:9094";
    }
}
