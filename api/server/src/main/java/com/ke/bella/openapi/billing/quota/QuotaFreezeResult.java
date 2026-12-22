package com.ke.bella.openapi.billing.quota;

import lombok.Builder;
import lombok.Value;

/**
 * 预冻结（FREEZE）执行结果。
 */
@Value
@Builder
public class QuotaFreezeResult {

    public enum Status {
        OK,
        ALREADY_EXISTS,
        REJECT_CHILD_QUOTA,
        REJECT_PARENT_QUOTA
    }

    Status status;

    long frozenMicroCents;

    String existingStatus;

    long currentUsedMicroCents;

    long currentFrozenMicroCents;

    public boolean isFrozen() {
        return status == Status.OK;
    }

    public boolean isAlreadyExists() {
        return status == Status.ALREADY_EXISTS;
    }

    public boolean isRejected() {
        return status == Status.REJECT_CHILD_QUOTA || status == Status.REJECT_PARENT_QUOTA;
    }
}
