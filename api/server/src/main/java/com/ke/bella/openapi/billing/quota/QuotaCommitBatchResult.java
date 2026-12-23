package com.ke.bella.openapi.billing.quota;

import lombok.Builder;
import lombok.Value;

/**
 * Redis Stream 单次微批消费统计结果。
 */
@Value
@Builder
public class QuotaCommitBatchResult {
    int fetched;
    int valid;
    int malformed;
    int inserted;
    int duplicated;
    int updatedMonthRows;
    int outboxInserted;
    int acked;

    public static QuotaCommitBatchResult empty() {
        return QuotaCommitBatchResult.builder()
                .fetched(0)
                .valid(0)
                .malformed(0)
                .inserted(0)
                .duplicated(0)
                .updatedMonthRows(0)
                .outboxInserted(0)
                .acked(0)
                .build();
    }
}
