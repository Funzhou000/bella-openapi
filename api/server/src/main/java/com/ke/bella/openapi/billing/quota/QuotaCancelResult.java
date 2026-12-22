package com.ke.bella.openapi.billing.quota;

import lombok.Builder;
import lombok.Value;

/**
 * 取消冻结（CANCEL / CANCEL_ZOMBIE）执行结果。
 */
@Value
@Builder
public class QuotaCancelResult {

    public enum Status {
        OK,
        NOT_EXPIRED
    }

    Status status;

    String detail;

    long releasedFrozenMicroCents;

    long expireAtMs;
}
