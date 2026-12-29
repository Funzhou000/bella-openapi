package com.ke.bella.openapi.billing.quota;

import lombok.Builder;
import lombok.Value;

/**
 * 第 3 层外账缺失幂等补账执行结果。
 */
@Value
@Builder
public class QuotaBackfillResult {

    public enum Status {
        COMPENSATED,
        ALREADY_EXISTS
    }

    Status status;

    String requestId;

    boolean ledgerInserted;

    int updatedMonthRows;

    boolean outboxInserted;

    boolean childRedisAdjusted;

    boolean parentRedisAdjusted;
}
