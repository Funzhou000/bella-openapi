package com.ke.bella.openapi.billing.quota;

import com.ke.bella.openapi.tables.pojos.BillingOutboxEventDB;

/**
 * Outbox 外部事件投递器策略接口（如告警通知、财务对账 Kafka）。
 * <p>
 * 解耦实际 I/O 投递，便于单测与集成测试注入成功/失败/延迟桩。
 */
@FunctionalInterface
public interface BillingOutboxPublisher {
    void publish(BillingOutboxEventDB event) throws Exception;
}
