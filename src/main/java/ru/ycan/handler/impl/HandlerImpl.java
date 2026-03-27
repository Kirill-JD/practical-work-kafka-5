package ru.ycan.handler.impl;

import lombok.extern.slf4j.Slf4j;
import ru.ycan.handler.Handler;
import ru.ycan.kafka.MessageConsumer;
import ru.ycan.kafka.impl.MessageConsumerImpl;

@Slf4j
public class HandlerImpl implements Handler {
    private static final String TOPIC_USERS = "pg.shop.public.users";
    private static final String TOPIC_ORDERS = "pg.shop.public.orders";
    private static final MessageConsumer MESSAGE_USERS_CONSUMER = new MessageConsumerImpl(TOPIC_USERS, "users_group_id");
    private static final MessageConsumer MESSAGE_ORDERS_CONSUMER = new MessageConsumerImpl(TOPIC_ORDERS, "orders_group_id");

    @Override
    public void startProcess() {
        readMessagesProcess();
    }

    /**
     * Запуск консьюмеров в отдельных потоках
     */
    private void readMessagesProcess() {
        new Thread(MESSAGE_USERS_CONSUMER::startReadMessages).start();
        new Thread(MESSAGE_ORDERS_CONSUMER::startReadMessages).start();
    }
}
