package com.ke.bella.openapi.billing.quota;

import lombok.Builder;
import lombok.Value;

/**
 * 结算（COMMIT）执行结果。
 */
@Value
@Builder
public class QuotaCommitResult {

    public enum Status {
        OK,
        IDEMPOTENT_OK,
        LATE_COMMITTED,
        ORPHAN_COMMITTED
    }

    Status status;

    long frozenMicroCents;

    long actualMicroCents;

    public boolean needsReconcileAlert() {
        return status == Status.LATE_COMMITTED || status == Status.ORPHAN_COMMITTED;
    }
}
