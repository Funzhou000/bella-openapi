package com.ke.bella.openapi.billing.quota;

import java.math.BigDecimal;
import java.util.Collections;
import java.util.List;

import lombok.Builder;
import lombok.Value;

/**
 * 第 1 层内账自洽校验（{@code apikey_cost_ledger} vs {@code apikey_month_cost}）执行结果。
 */
@Value
@Builder
public class InternalReconcileResult {

    String month;

    int checkedAks;

    int matchedAks;

    int diffAks;

    int diffsRecorded;

    List<AkDiffDetail> diffs;

    public static InternalReconcileResult empty(String month) {
        return InternalReconcileResult.builder()
                .month(month)
                .diffs(Collections.emptyList())
                .build();
    }

    @Value
    @Builder
    public static class AkDiffDetail {
        String akCode;
        BigDecimal expectedCents;
        BigDecimal actualCents;
        BigDecimal diffCents;
        String diffKey;
    }
}
