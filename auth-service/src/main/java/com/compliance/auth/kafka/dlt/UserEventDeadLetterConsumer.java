package com.compliance.auth.kafka.dlt;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import com.compliance.common.kafka.constants.KafkaTopics;
import com.compliance.common.kafka.dlt.BaseDeadLetterConsumer;
import com.compliance.common.kafka.event.FailedEventFactory;
import com.compliance.common.kafka.event.UserEvent;
import com.compliance.common.kafka.repository.FailedEventRepository;

import lombok.extern.slf4j.Slf4j;

@Slf4j
@Component
public class UserEventDeadLetterConsumer
        extends BaseDeadLetterConsumer<UserEvent> {

    public UserEventDeadLetterConsumer(
            FailedEventRepository failedEventRepository,
            FailedEventFactory failedEventFactory) {

        super(failedEventRepository, failedEventFactory, "auth-service");
    }

    @KafkaListener(
            topics = {
                    KafkaTopics.USER_EVENTS_DLT,
                    KafkaTopics.USER_EVENTS_DLT_LEGACY
            },
            groupId = KafkaTopics.AUTH_DLT_GROUP,
            containerFactory = "dltKafkaListenerContainerFactory"
    )
    public void consume(
            UserEvent event,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {

        if (event == null) {
            log.error("AUTH DLT EMPTY topic={}", topic);
            return;
        }

        logDlt(topic, event);
    }
}