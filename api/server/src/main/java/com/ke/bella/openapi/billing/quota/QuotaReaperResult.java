package com.ke.bella.openapi.billing.quota;

import lombok.Builder;
import lombok.Value;

/**
 * 僵尸冻结回收器（{@link QuotaZombieReaperTask}）单分片或全分片扫描统计结果。
 */
@Value
@Builder
public class QuotaReaperResult {

    int shardsScanned;

    int shardsSkippedLocked;

    int expiredFetched;

    int reclaimed;

    int cleanedStale;

    int notExpired;

    int malformedRemoved;

    int diffsRecorded;

    int failed;

    long totalReleasedMicroCents;

    public static QuotaReaperResult empty() {
        return QuotaReaperResult.builder().build();
    }

    public static QuotaReaperResult skippedLocked() {
        return QuotaReaperResult.builder()
                .shardsSkippedLocked(1)
                .build();
    }

    public QuotaReaperResult plus(QuotaReaperResult other) {
        if(other == null) {
            return this;
        }
        return QuotaReaperResult.builder()
                .shardsScanned(this.shardsScanned + other.shardsScanned)
                .shardsSkippedLocked(this.shardsSkippedLocked + other.shardsSkippedLocked)
                .expiredFetched(this.expiredFetched + other.expiredFetched)
                .reclaimed(this.reclaimed + other.reclaimed)
                .cleanedStale(this.cleanedStale + other.cleanedStale)
                .notExpired(this.notExpired + other.notExpired)
                .malformedRemoved(this.malformedRemoved + other.malformedRemoved)
                .diffsRecorded(this.diffsRecorded + other.diffsRecorded)
                .failed(this.failed + other.failed)
                .totalReleasedMicroCents(this.totalReleasedMicroCents + other.totalReleasedMicroCents)
                .build();
    }
}
