package com.ke.bella.openapi.billing.quota;

import java.math.BigDecimal;
import java.time.Clock;
import java.util.Collection;
import java.util.concurrent.TimeUnit;

import org.redisson.api.RLock;
import org.redisson.api.RScoredSortedSet;
import org.redisson.api.RedissonClient;
import org.redisson.client.RedisException;
import org.redisson.client.codec.StringCodec;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import com.ke.bella.openapi.db.repo.QuotaReconcileDiffRepo;

import lombok.extern.slf4j.Slf4j;

/**
 * 僵尸冻结回收器（Reaper / Sweeper，对齐 RFC-001 V1.1 §6.1 & §7.4）。
 * <p>
 * 后台定时任务默认通过 {@code bella.quota.billing.reaper.enabled=false} 关闭；
 * 开启后<b>不受全局 {@code mode == OFF} 回滚开关影响</b>（「只关入口、绝不停后台」），
 * 且路由构造严禁依赖 {@link QuotaRouteResolver}。
 */
@Slf4j
@Component
public class QuotaZombieReaperTask {

    private static final String ZOMBIE_DIFF_KEY_PREFIX = "ZOMBIE:";

    private final RedissonClient redissonClient;
    private final RedisQuotaLedgerService ledgerService;
    private final QuotaReconcileDiffRepo reconcileDiffRepo;
    private final QuotaBillingProperties properties;
    private final Clock clock;
    private final QuotaMetricsRecorder metricsRecorder;

    @Autowired
    public QuotaZombieReaperTask(RedissonClient redissonClient,
            RedisQuotaLedgerService ledgerService,
            QuotaReconcileDiffRepo reconcileDiffRepo,
            QuotaBillingProperties properties,
            @Autowired(required = false) QuotaMetricsRecorder metricsRecorder) {
        this(redissonClient, ledgerService, reconcileDiffRepo, properties, Clock.systemDefaultZone(), metricsRecorder);
    }

    public QuotaZombieReaperTask(RedissonClient redissonClient,
            RedisQuotaLedgerService ledgerService,
            QuotaReconcileDiffRepo reconcileDiffRepo,
            QuotaBillingProperties properties,
            Clock clock) {
        this(redissonClient, ledgerService, reconcileDiffRepo, properties, clock, null);
    }

    public QuotaZombieReaperTask(RedissonClient redissonClient,
            RedisQuotaLedgerService ledgerService,
            QuotaReconcileDiffRepo reconcileDiffRepo,
            QuotaBillingProperties properties,
            Clock clock,
            QuotaMetricsRecorder metricsRecorder) {
        if(redissonClient == null) {
            throw new IllegalArgumentException("redissonClient must not be null");
        }
        if(ledgerService == null) {
            throw new IllegalArgumentException("ledgerService must not be null");
        }
        if(reconcileDiffRepo == null) {
            throw new IllegalArgumentException("reconcileDiffRepo must not be null");
        }
        if(properties == null) {
            throw new IllegalArgumentException("properties must not be null");
        }
        if(clock == null) {
            throw new IllegalArgumentException("clock must not be null");
        }
        this.redissonClient = redissonClient;
        this.ledgerService = ledgerService;
        this.reconcileDiffRepo = reconcileDiffRepo;
        this.properties = properties;
        this.clock = clock;
        this.metricsRecorder = metricsRecorder;
    }

    @Scheduled(fixedDelayString = "${bella.quota.billing.reaper.poll-interval-ms:15000}")
    public void scheduledReapAllShards() {
        // 遵循 RFC §7.4「只关入口、绝不停后台」：回滚切 mode=OFF 时仍须继续回收残留僵尸冻结
        if(!properties.getReaper().isEnabled()) {
            return;
        }
        reapAllShards();
    }

    public QuotaReaperResult reapAllShards() {
        int shardCount = properties.getEffectiveShardCount();
        QuotaReaperResult total = QuotaReaperResult.empty();
        for(int shard = 0; shard < shardCount; shard++) {
            try {
                total = total.plus(reapShardOnce(shard, false));
            } catch (Exception e) {
                log.error("Failed to reap zombie freezes for shard={}, shadow=false", shard, e);
            }
        }
        if(properties.getReaper().isScanShadow()) {
            for(int shard = 0; shard < shardCount; shard++) {
                try {
                    total = total.plus(reapShardOnce(shard, true));
                } catch (Exception e) {
                    log.error("Failed to reap zombie freezes for shard={}, shadow=true", shard, e);
                }
            }
        }
        return total;
    }

    /**
     * 扫描并回收单个分片的超期僵尸冻结。
     * <p>
     * 实现契约（6 步）：
     * <ol>
     *     <li><b>参数校验与 Key 构造</b>：若 {@code shard < 0} 抛 {@link IllegalArgumentException}；
     *         构造 {@code hashTag = "{q:" + shard + "}"}、
     *         {@code lockKey = QuotaRedisKeys.reaperLockKey(hashTag, shadow)}、
     *         {@code zsetKey = QuotaRedisKeys.freezeZSetKey(hashTag, shadow)}；</li>
     *     <li><b>非阻塞抢占分片锁</b>（性能优化，非幂等底线）：
     *         获取 {@code RLock lock = redissonClient.getLock(lockKey)}，执行
     *         {@code lock.tryLock(0L, properties.getReaper().getEffectiveLockLeaseSeconds(), TimeUnit.SECONDS)}；
     *         抢不到立即返回 {@link QuotaReaperResult#skippedLocked()}；
     *         遇 {@link InterruptedException} 恢复中断标志并返回 {@link QuotaReaperResult#skippedLocked()}；
     *         在 {@code finally} 中仅当 {@code locked && lock.isHeldByCurrentThread()} 时解锁
     *         （捕获 {@link IllegalMonitorStateException} / {@link RedisException} 打 WARN）；</li>
     *     <li><b>捞取超期候选</b>：获取 {@code long nowMs = clock.millis()} 与
     *         {@code int batchSize = properties.getReaper().getEffectiveBatchSize()}；
     *         通过 {@code redissonClient.getScoredSortedSet(zsetKey, StringCodec.INSTANCE)}
     *         调用 {@code valueRange(Double.NEGATIVE_INFINITY, true, (double) nowMs, true, 0, batchSize)}；
     *         若为空或 null，直接返回 {@code shardsScanned = 1} 的结果；</li>
     *     <li><b>逐条解析与坏 Member 隔离</b>（防 ZSet 头部饥饿）：
     *         调用 {@code QuotaRedisKeys.parseZSetMember(rawMember)}；
     *         捕获 {@link IllegalArgumentException} 时打 WARN 并调用 {@code zset.remove(rawMember)} 清除脏数据，
     *         累加 {@code malformedRemoved} 后 {@code continue}；</li>
     *     <li><b>调用 {@code cancel.lua(zombie=true)} 与精准三态分流</b>
     *         （单条异常 {@code catch (RuntimeException)} 打 ERROR 累加 {@code failed}，绝不阻塞后续 member）：
     *         构造 {@link QuotaCancelRequest}（{@code route = buildRouteDecision(member, shard, shadow)}、
     *         {@code requestId = member.getRequestId()}、{@code month = member.getMonth()}、
     *         {@code zombie = true}、{@code nowMs = nowMs}）调用 {@code ledgerService.cancel(request)}：
     *         <ul>
     *             <li>{@code result.getStatus() == QuotaCancelResult.Status.NOT_EXPIRED}：
     *                 累加 {@code notExpired}（不清理、不落工单）；</li>
     *             <li>{@code result.isZombieReleased()}：
     *                 累加 {@code reclaimed} 与 {@code totalReleasedMicroCents += result.getReleasedFrozenMicroCents()}；
     *                 仅当 {@code !shadow} 时调用 {@link #recordZombieDiff(QuotaFreezeZSetMember, int, long, long)}
     *                 （返回 {@code true} 累加 {@code diffsRecorded}）；</li>
     *             <li>其余 {@code OK}（{@code COMMITTED} / {@code CANCELLED} / {@code MISSING} 等残留索引清理）：
     *                 累加 {@code cleanedStale}（Lua 已顺手 {@code ZREM}，绝不重复落僵尸工单）；</li>
     *         </ul>
     *     </li>
     *     <li><b>组装并返回统计结果</b>（{@code shardsScanned = 1}）。</li>
     * </ol>
     */
    public QuotaReaperResult reapShardOnce(int shard, boolean shadow) {
        if (shard < 0) {
            throw new IllegalArgumentException("shard must be non-negative, got: " + shard);
        }
        int reclaimed = 0;
        int cleanedStale = 0;
        int notExpired = 0;
        int malformedRemoved = 0;
        int diffsRecorded = 0;
        int failed = 0;
        long totalReleasedMicroCents = 0L;
        String hashTag = "{q:" + shard + "}";
        String lockKey = QuotaRedisKeys.reaperLockKey(hashTag, shadow);
        String zsetKey = QuotaRedisKeys.freezeZSetKey(hashTag, shadow);
        // 非阻塞抢占分片锁（性能优化，非幂等底线）
        RLock lock = redissonClient.getLock(lockKey);
        boolean locked = false;
        try {
            locked = lock.tryLock(0L, properties.getReaper().getEffectiveLockLeaseSeconds(), TimeUnit.SECONDS);
            if (!locked) {
                return QuotaReaperResult.skippedLocked();
            }
            long nowMs = clock.millis();
            int batchSize = properties.getReaper().getEffectiveBatchSize();
            RScoredSortedSet<String> zset = redissonClient.getScoredSortedSet(zsetKey, StringCodec.INSTANCE);
            Collection<String> expiredMembers = zset.valueRange(
                    Double.NEGATIVE_INFINITY, true, (double) nowMs, true, 0, batchSize);
            if (expiredMembers == null || expiredMembers.isEmpty()) {
                return QuotaReaperResult.builder().shardsScanned(1).build();
            }

            for (String rawMember : expiredMembers) {
                QuotaFreezeZSetMember member;
                try {
                    member = QuotaRedisKeys.parseZSetMember(rawMember);
                } catch (IllegalArgumentException e) {
                    log.warn("Removing malformed freeze ZSet member: zsetKey={}, rawMember={}, reason={}",
                            zsetKey, rawMember, e.getMessage());
                    try {
                        zset.remove(rawMember);
                        malformedRemoved++;
                    } catch (RuntimeException removeEx) {
                        failed++;
                        log.error("Failed to remove malformed freeze ZSet member: zsetKey={}, rawMember={}",
                                zsetKey, rawMember, removeEx);
                    }
                    continue;
                }
                try {
                    QuotaRouteDecision route = buildRouteDecision(member, shard, shadow);
                    QuotaCancelRequest cancelRequest = QuotaCancelRequest.builder()
                            .route(route)
                            .requestId(member.getRequestId())
                            .month(member.getMonth())
                            .zombie(true)
                            .nowMs(nowMs)
                            .build();
                    QuotaCancelResult result = ledgerService.cancel(cancelRequest);
                    if (result.getStatus() == QuotaCancelResult.Status.NOT_EXPIRED) {
                        notExpired++;
                    } else if (result.isZombieReleased()) {
                        reclaimed++;
                        totalReleasedMicroCents += result.getReleasedFrozenMicroCents();
                        if (!shadow) {
                            if (metricsRecorder != null) {
                                metricsRecorder.recordZombieReclaimed(shard);
                            }
                            diffsRecorded += recordZombieDiff(member, shard, result.getReleasedFrozenMicroCents(), nowMs) ? 1 : 0;
                        }
                    } else {
                        cleanedStale++;
                    }
                } catch (RuntimeException e) {
                    failed++;
                    log.error("Failed to cancel zombie freeze: zsetKey={}, rawMember={}",
                            zsetKey, rawMember, e);
                }
            }
            return QuotaReaperResult.builder()
                    .shardsScanned(1)
                    .expiredFetched(expiredMembers.size())
                    .reclaimed(reclaimed)
                    .cleanedStale(cleanedStale)
                    .notExpired(notExpired)
                    .malformedRemoved(malformedRemoved)
                    .diffsRecorded(diffsRecorded)
                    .failed(failed)
                    .totalReleasedMicroCents(totalReleasedMicroCents)
                    .build();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return QuotaReaperResult.skippedLocked();
        } finally {
            try {
                if (locked && lock.isHeldByCurrentThread()) {
                    lock.unlock();
                }
            } catch (IllegalMonitorStateException | RedisException e) {
                log.warn("Failed to unlock reaper lock: lockKey={}, shard={}, shadow={}", lockKey, shard, shadow, e);
            }
        }
    }

    /**
     * 直接基于 ZSet Member 与分片信息构造 {@link QuotaRouteDecision}（严禁调用 {@link QuotaRouteResolver}）。
     * 确保全局回滚切 {@code mode = OFF} 时 Reaper 仍能准确清理残留冻结。
     */
    protected QuotaRouteDecision buildRouteDecision(QuotaFreezeZSetMember member, int shard, boolean shadow) {
        return QuotaRouteDecision.builder()
                .akCode(member.getAkCode())
                .parentAkCode(member.getParentAkCode())
                .rootAkCode(member.getRootAkCode())
                .shard(shard)
                .hashTag("{q:" + shard + "}")
                .mode(shadow ? QuotaMode.SHADOW : QuotaMode.ENFORCE)
                .build();
    }

    /**
     * 幂等写入 {@code ZOMBIE_TIMEOUT(OPEN)} 工单（DB 写入失败仅告警返回 {@code false}，不影响已完成释放的 Redis 状态）。
     * <p>
     * 金额口径：{@code expected_amount = 0}、{@code actual_amount = releasedCents}、
     * {@code diff_amount = -releasedCents}（对齐表注释 {@code expected - actual}）。
     */
    protected boolean recordZombieDiff(QuotaFreezeZSetMember member, int shard, long releasedMicroCents, long nowMs) {
        String diffKey = ZOMBIE_DIFF_KEY_PREFIX + member.getRequestId();
        BigDecimal releasedCents = QuotaAmountConverter.microCentsToCents(releasedMicroCents);
        BigDecimal expected = BigDecimal.ZERO;
        BigDecimal diff = expected.subtract(releasedCents);
        String detail = "shard=" + shard
                + ", parentAk=" + member.getParentAkCode()
                + ", releasedFrozenCents=" + releasedCents.toPlainString()
                + ", nowMs=" + nowMs;
        try {
            return reconcileDiffRepo.insertIgnore(
                    diffKey,
                    QuotaReconcileDiffRepo.DIFF_TYPE_ZOMBIE_TIMEOUT,
                    member.getAkCode(),
                    member.getMonth(),
                    member.getRequestId(),
                    expected,
                    releasedCents,
                    diff,
                    QuotaReconcileDiffRepo.STATUS_OPEN,
                    detail);
        } catch (RuntimeException e) {
            log.error("Failed to persist ZOMBIE_TIMEOUT diff: diffKey={}, shard={}, akCode={}",
                    diffKey, shard, member.getAkCode(), e);
            return false;
        }
    }
}
