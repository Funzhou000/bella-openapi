package com.ke.bella.openapi.billing.quota;

import java.time.Clock;
import java.time.LocalDateTime;
import java.time.temporal.ChronoUnit;
import java.util.List;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import com.ke.bella.openapi.db.repo.BillingOutboxRepo;
import com.ke.bella.openapi.tables.pojos.BillingOutboxEventDB;

import lombok.extern.slf4j.Slf4j;

/**
 * Outbox 后台投递与死信兜底任务。
 * <p>
 * 严格遵循「短事务 {@code FOR UPDATE SKIP LOCKED} 抢占置 {@code PROCESSING(4)} 并提交释锁 →
 * 事务外调用外部 {@link BillingOutboxPublisher} → 带租约时间戳 CAS 回写 {@code SENT(1)} / 退避 {@code FAILED(2)} / {@code DEAD(3)}」。
 * 后台定时任务默认通过 {@code bella.quota.billing.outbox.relay-enabled=false} 关闭。
 */
@Slf4j
@Component
public class BillingOutboxRelayTask {

    private final BillingOutboxRepo outboxRepo;
    private final BillingOutboxPublisher publisher;
    private final TransactionTemplate transactionTemplate;
    private final QuotaBillingProperties properties;
    private final Clock clock;
    private final QuotaMetricsRecorder metricsRecorder;

    @Autowired
    public BillingOutboxRelayTask(BillingOutboxRepo outboxRepo,
            BillingOutboxPublisher publisher,
            PlatformTransactionManager transactionManager,
            QuotaBillingProperties properties,
            @Autowired(required = false) QuotaMetricsRecorder metricsRecorder) {
        this(outboxRepo, publisher, new TransactionTemplate(transactionManager), properties,
                Clock.systemDefaultZone(), metricsRecorder);
    }

    public BillingOutboxRelayTask(BillingOutboxRepo outboxRepo,
            BillingOutboxPublisher publisher,
            TransactionTemplate transactionTemplate,
            QuotaBillingProperties properties,
            Clock clock) {
        this(outboxRepo, publisher, transactionTemplate, properties, clock, null);
    }

    public BillingOutboxRelayTask(BillingOutboxRepo outboxRepo,
            BillingOutboxPublisher publisher,
            TransactionTemplate transactionTemplate,
            QuotaBillingProperties properties,
            Clock clock,
            QuotaMetricsRecorder metricsRecorder) {
        this.outboxRepo = outboxRepo;
        this.publisher = publisher;
        this.transactionTemplate = transactionTemplate;
        this.properties = properties;
        this.clock = clock;
        this.metricsRecorder = metricsRecorder;
    }

    public BillingOutboxRelayResult relayOnce() {
        return relayOnce(properties.getOutbox().getBatchSize());
    }

    public BillingOutboxRelayResult relayOnce(int batchSize) {
        int leaseSeconds = properties.getOutbox().getLeaseSeconds();
        int maxRetries = properties.getOutbox().getMaxRetries();
        LocalDateTime claimTime = LocalDateTime.now(clock).truncatedTo(ChronoUnit.SECONDS);

        // 1. 短事务抢占并立刻提交释锁，绝不在事务内做外部 I/O
        List<BillingOutboxEventDB> claimedEvents = transactionTemplate.execute(
                status -> outboxRepo.claimBatch(batchSize, claimTime, leaseSeconds));
        if(claimedEvents == null || claimedEvents.isEmpty()) {
            return BillingOutboxRelayResult.empty();
        }

        int sent = 0;
        int failed = 0;
        int dead = 0;
        int casMissed = 0;

        // 2. 事务外逐条投递并带租约 token 执行 CAS 状态回写
        for(BillingOutboxEventDB event : claimedEvents) {
            LocalDateTime claimedLeaseAt = event.getNextRetryAt();
            try {
                publisher.publish(event);
                if(outboxRepo.markSent(event.getId(), claimedLeaseAt)) {
                    sent++;
                } else {
                    casMissed++;
                    log.warn("Outbox CAS miss on markSent (lease likely reclaimed): id={}, eventId={}",
                            event.getId(), event.getEventId());
                }
            } catch (Exception e) {
                int nextRetryCount = (event.getRetryCount() == null ? 0 : event.getRetryCount()) + 1;
                String errorMsg = e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
                if(nextRetryCount >= maxRetries) {
                    if(outboxRepo.markDead(event.getId(), claimedLeaseAt, nextRetryCount, errorMsg)) {
                        dead++;
                        if(metricsRecorder != null) {
                            metricsRecorder.recordOutboxDead(event.getEventType());
                        }
                        log.error("Outbox event moved to DEAD after {} attempts: id={}, eventId={}, error={}",
                                nextRetryCount, event.getId(), event.getEventId(), errorMsg);
                    } else {
                        casMissed++;
                        log.warn("Outbox CAS miss on markDead (lease likely reclaimed): id={}, eventId={}",
                                event.getId(), event.getEventId());
                    }
                } else {
                    int backoffSeconds = properties.getOutbox().resolveBackoffSeconds(nextRetryCount);
                    LocalDateTime nextRetryAt = LocalDateTime.now(clock)
                            .truncatedTo(ChronoUnit.SECONDS)
                            .plusSeconds(backoffSeconds);
                    if(outboxRepo.markFailed(event.getId(), claimedLeaseAt, nextRetryCount, nextRetryAt, errorMsg)) {
                        failed++;
                    } else {
                        casMissed++;
                        log.warn("Outbox CAS miss on markFailed (lease likely reclaimed): id={}, eventId={}",
                                event.getId(), event.getEventId());
                    }
                }
            }
        }

        return BillingOutboxRelayResult.builder()
                .claimed(claimedEvents.size())
                .sent(sent)
                .failed(failed)
                .dead(dead)
                .casMissed(casMissed)
                .build();
    }

    @Scheduled(fixedDelayString = "${bella.quota.billing.outbox.poll-interval-ms:1000}")
    public void scheduledRelay() {
        // 遵循 RFC 7.4「只关入口、绝不停后台」：回滚切 mode=OFF 时仍须继续投递在途 Outbox 事件
        if(!properties.getOutbox().isRelayEnabled()) {
            return;
        }
        try {
            relayOnce();
        } catch (Exception e) {
            log.error("Failed to relay billing outbox events", e);
        }
    }
}
