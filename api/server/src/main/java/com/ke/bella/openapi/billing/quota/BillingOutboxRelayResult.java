package com.ke.bella.openapi.billing.quota;

import lombok.Builder;
import lombok.Value;

/**
 * Outbox 单次扫描投递结果统计。
 */
@Value
@Builder
public class BillingOutboxRelayResult {
    int claimed;
    int sent;
    int failed;
    int dead;
    int casMissed;

    public static BillingOutboxRelayResult empty() {
        return BillingOutboxRelayResult.builder()
                .claimed(0)
                .sent(0)
                .failed(0)
                .dead(0)
                .casMissed(0)
                .build();
    }
}
