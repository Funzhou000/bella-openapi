package com.ke.bella.openapi.billing.quota;

import lombok.Builder;
import lombok.Value;

/**
 * 在线对账增量纠偏（{@code adjust_used.lua}）执行结果。
 */
@Value
@Builder
public class QuotaAdjustResult {

    public enum Status {
        ADJUSTED,
        MISSING,
        NOOP
    }

    Status status;

    long appliedDeltaMicroCents;

    long newUsedMicroCents;

    public boolean isAdjusted() {
        return status == Status.ADJUSTED;
    }
}
