package com.ke.bella.openapi.billing.quota;

import lombok.Builder;
import lombok.Value;

/**
 * 第 2 层账实缓存核对（MySQL {@code apikey_month_cost} vs Redis {@code used}）执行结果。
 */
@Value
@Builder
public class CacheReconcileResult {

    String month;

    int shardsChecked;

    int shardsSkippedInFlight;

    int aksChecked;

    int aksSkippedKeyMissing;

    int aksMatched;

    int aksAutoFixed;

    int aksFuseTripped;

    int aksSkippedInFlightAfterRecheck;

    int diffsRecorded;

    int failed;

    public static CacheReconcileResult empty(String month) {
        return CacheReconcileResult.builder()
                .month(month)
                .build();
    }
}
