package com.ke.bella.openapi.billing.quota;

import org.springframework.stereotype.Component;

import com.ke.bella.openapi.tables.pojos.BillingOutboxEventDB;

import lombok.extern.slf4j.Slf4j;

/**
 * 默认 Outbox 投递实现（PR-3 占位日志投递，后续可平滑替换为 Kafka / 告警通道）。
 */
@Slf4j
@Component
public class LoggingBillingOutboxPublisher implements BillingOutboxPublisher {

    @Override
    public void publish(BillingOutboxEventDB event) {
        log.info("Published billing outbox event: id={}, eventId={}, aggregateId={}, eventType={}",
                event.getId(), event.getEventId(), event.getAggregateId(), event.getEventType());
    }
}
