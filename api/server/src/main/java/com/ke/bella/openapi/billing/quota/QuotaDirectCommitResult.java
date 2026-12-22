package com.ke.bella.openapi.billing.quota;

import lombok.Builder;
import lombok.Value;

/**
 * 非 Chat 端点无冻结直接入账（DIRECT_COMMIT）执行结果。
 */
@Value
@Builder
public class QuotaDirectCommitResult {

    public enum Status {
        OK,
        IDEMPOTENT_OK
    }

    Status status;

    long actualMicroCents;
}
