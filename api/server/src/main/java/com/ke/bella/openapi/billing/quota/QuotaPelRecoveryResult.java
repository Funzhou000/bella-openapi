package com.ke.bella.openapi.billing.quota;

import lombok.Builder;
import lombok.Value;

/**
 * PEL 崩溃恢复单次扫描与处理结果统计。
 */
@Value
@Builder
public class QuotaPelRecoveryResult {
    int scannedPending;
    int claimed;
    int recovered;
    int poisoned;
    int failed;
    long trimmed;

    public static QuotaPelRecoveryResult empty() {
        return QuotaPelRecoveryResult.builder()
                .scannedPending(0)
                .claimed(0)
                .recovered(0)
                .poisoned(0)
                .failed(0)
                .trimmed(0L)
                .build();
    }
}
