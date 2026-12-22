package com.ke.bella.openapi.billing.quota;

import lombok.Builder;
import lombok.Value;

/**
 * Redis AK 月账本快照（金额单位均为微厘）。
 */
@Value
@Builder
public class QuotaBalanceSnapshot {

    String akCode;

    String month;

    long usedMicroCents;

    long frozenMicroCents;

    public long getTotalMicroCents() {
        return usedMicroCents + frozenMicroCents;
    }
}
