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

    boolean transitionedFromFrozen;

    long expireAtMs;

    /**
     * 是否真正从 {@code FROZEN} 状态迁移至 {@code CANCELLED}（区分残留索引清理）。
     */
    public boolean isZombieReleased() {
        return transitionedFromFrozen
                || (status == Status.OK && "CANCELLED".equals(detail) && releasedFrozenMicroCents > 0L);
    }
}
