package com.ke.bella.openapi.billing.quota;

import java.time.Duration;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import lombok.extern.slf4j.Slf4j;

/**
 * 配额防超扣与计费一致性 Prometheus/Micrometer 指标记录器（RFC-001 V1.1 §7.3）。
 * <p>
 * <ul>
 *     <li>构造空安全：单测未注入 {@link MeterRegistry} 时自动退化为 no-op；</li>
 *     <li>所有 {@link Gauge} 均由内部 {@link ConcurrentHashMap} 强引用持有 backing {@link AtomicLong}，
 *         防止 Micrometer 弱引用在 GC 后变为 {@code NaN}；</li>
 *     <li>缓存热路径 {@link Timer} / {@link Counter} 实例，避免逐请求重复分配 Builder。</li>
 * </ul>
 */
@Slf4j
@Component
public class QuotaMetricsRecorder {

    public static final String METRIC_FREEZE_LATENCY = "quota_freeze_latency";
    public static final String METRIC_FREEZE_TOTAL = "quota_freeze_total";
    public static final String METRIC_CIRCUIT_BREAKER_OPEN = "quota_circuit_breaker_open";
    public static final String METRIC_RECONCILE_INTERNAL_DIFF = "quota_reconcile_internal_diff";
    public static final String METRIC_OUTBOX_DEAD_TOTAL = "quota_outbox_dead_total";
    public static final String METRIC_STREAM_PENDING = "quota_stream_pending";
    public static final String METRIC_ZOMBIE_RECLAIMED_TOTAL = "quota_zombie_reclaimed_total";

    public static final String RESULT_OK = "ok";
    public static final String RESULT_INSUFFICIENT = "insufficient";
    public static final String RESULT_NEED_INIT = "need_init";
    public static final String RESULT_INFRA_ERROR = "infra_error";
    public static final String RESULT_FALLBACK_OPEN = "fallback_open";
    public static final String RESULT_FALLBACK_CLOSED = "fallback_closed";

    private static final Pattern SHARD_TAG_PATTERN = Pattern.compile("\\{q:(\\d+)}");
    private static final String UNKNOWN = "unknown";

    private final MeterRegistry meterRegistry;
    private final ConcurrentHashMap<String, Timer> freezeLatencyTimers = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Counter> freezeResultCounters = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Counter> outboxDeadCounters = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Integer, Counter> zombieReclaimedCounters = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AtomicLong> reconcileInternalDiffGauges = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Integer, AtomicLong> streamPendingGauges = new ConcurrentHashMap<>();
    private final Set<String> boundCircuitBreakerClusters = ConcurrentHashMap.newKeySet();

    @Autowired
    public QuotaMetricsRecorder(
            @Autowired(required = false) MeterRegistry meterRegistry,
            @Autowired(required = false) QuotaCircuitBreaker circuitBreaker) {
        this.meterRegistry = meterRegistry;
        if(circuitBreaker != null) {
            bindCircuitBreaker(circuitBreaker);
        }
    }

    public QuotaMetricsRecorder(MeterRegistry meterRegistry) {
        this(meterRegistry, null);
    }

    public static QuotaMetricsRecorder noop() {
        return new QuotaMetricsRecorder(null, null);
    }

    public void bindCircuitBreaker(QuotaCircuitBreaker circuitBreaker) {
        if(meterRegistry == null || circuitBreaker == null) {
            return;
        }
        String cluster = StringUtils.defaultIfBlank(circuitBreaker.getClusterName(), "default");
        if(!boundCircuitBreakerClusters.add(cluster)) {
            return;
        }
        try {
            Gauge.builder(METRIC_CIRCUIT_BREAKER_OPEN, circuitBreaker, cb -> cb.isDegraded() ? 1.0d : 0.0d)
                    .description("Whether the Redis quota circuit breaker is degraded (1=OPEN/HALF_OPEN, 0=CLOSED)")
                    .tag("cluster", cluster)
                    .register(meterRegistry);
        } catch (RuntimeException e) {
            boundCircuitBreakerClusters.remove(cluster);
            log.warn("Failed to register {} gauge for cluster={}", METRIC_CIRCUIT_BREAKER_OPEN, cluster, e);
        }
    }

    public void recordFreezeLatency(QuotaMode mode, long durationNanos) {
        if(meterRegistry == null || durationNanos < 0L) {
            return;
        }
        String modeTag = mode != null ? mode.name().toLowerCase() : UNKNOWN;
        try {
            Timer timer = freezeLatencyTimers.computeIfAbsent(modeTag, tag -> Timer.builder(METRIC_FREEZE_LATENCY)
                    .description("Latency of Redis quota FREEZE operation")
                    .tag("mode", tag)
                    .publishPercentileHistogram(true)
                    .serviceLevelObjectives(
                            Duration.ofMillis(1),
                            Duration.ofMillis(2),
                            Duration.ofMillis(5),
                            Duration.ofMillis(10),
                            Duration.ofMillis(25),
                            Duration.ofMillis(50),
                            Duration.ofMillis(100),
                            Duration.ofMillis(200),
                            Duration.ofMillis(500))
                    .register(meterRegistry));
            timer.record(durationNanos, TimeUnit.NANOSECONDS);
        } catch (RuntimeException e) {
            log.warn("Failed to record {} for mode={}", METRIC_FREEZE_LATENCY, modeTag, e);
        }
    }

    public void recordFreezeResult(String result) {
        if(meterRegistry == null) {
            return;
        }
        String tag = StringUtils.defaultIfBlank(result, UNKNOWN);
        try {
            Counter counter = freezeResultCounters.computeIfAbsent(tag, r -> Counter.builder(METRIC_FREEZE_TOTAL)
                    .description("Total count of Redis quota freeze and fallback outcomes")
                    .tag("result", r)
                    .register(meterRegistry));
            counter.increment();
        } catch (RuntimeException e) {
            log.warn("Failed to record {} for result={}", METRIC_FREEZE_TOTAL, tag, e);
        }
    }

    public void recordReconcileInternalDiff(String month, long diffAks) {
        if(meterRegistry == null) {
            return;
        }
        String monthTag = StringUtils.defaultIfBlank(month, UNKNOWN);
        long safeDiff = Math.max(0L, diffAks);
        try {
            AtomicLong holder = reconcileInternalDiffGauges.computeIfAbsent(monthTag, m -> {
                AtomicLong ref = new AtomicLong(0L);
                Gauge.builder(METRIC_RECONCILE_INTERNAL_DIFF, ref, AtomicLong::get)
                        .description("Number of AKs with internal ledger vs month summary mismatch")
                        .tag("month", m)
                        .register(meterRegistry);
                return ref;
            });
            holder.set(safeDiff);
        } catch (RuntimeException e) {
            log.warn("Failed to record {} for month={}", METRIC_RECONCILE_INTERNAL_DIFF, monthTag, e);
        }
    }

    public void recordOutboxDead(String eventType) {
        if(meterRegistry == null) {
            return;
        }
        String typeTag = StringUtils.defaultIfBlank(eventType, UNKNOWN);
        try {
            Counter counter = outboxDeadCounters.computeIfAbsent(typeTag, t -> Counter.builder(METRIC_OUTBOX_DEAD_TOTAL)
                    .description("Total count of billing outbox events moved to DEAD status")
                    .tag("event_type", t)
                    .register(meterRegistry));
            counter.increment();
        } catch (RuntimeException e) {
            log.warn("Failed to record {} for event_type={}", METRIC_OUTBOX_DEAD_TOTAL, typeTag, e);
        }
    }

    public void recordStreamPending(int shard, long pendingCount) {
        if(meterRegistry == null || shard < 0) {
            return;
        }
        long safePending = Math.max(0L, pendingCount);
        try {
            AtomicLong holder = streamPendingGauges.computeIfAbsent(shard, s -> {
                AtomicLong ref = new AtomicLong(0L);
                Gauge.builder(METRIC_STREAM_PENDING, ref, AtomicLong::get)
                        .description("Current pending entries count in Redis quota commit stream shard")
                        .tag("shard", String.valueOf(s))
                        .register(meterRegistry);
                return ref;
            });
            holder.set(safePending);
        } catch (RuntimeException e) {
            log.warn("Failed to record {} for shard={}", METRIC_STREAM_PENDING, shard, e);
        }
    }

    public void recordStreamPendingForKey(String streamKey, long pendingCount) {
        int shard = extractShardFromStreamKey(streamKey);
        if(shard >= 0) {
            recordStreamPending(shard, pendingCount);
        }
    }

    public void recordZombieReclaimed(int shard) {
        if(meterRegistry == null || shard < 0) {
            return;
        }
        try {
            Counter counter = zombieReclaimedCounters.computeIfAbsent(shard, s -> Counter.builder(METRIC_ZOMBIE_RECLAIMED_TOTAL)
                    .description("Total count of zombie frozen quota entries reclaimed by Reaper")
                    .tag("shard", String.valueOf(s))
                    .register(meterRegistry));
            counter.increment();
        } catch (RuntimeException e) {
            log.warn("Failed to record {} for shard={}", METRIC_ZOMBIE_RECLAIMED_TOTAL, shard, e);
        }
    }

    public static int extractShardFromStreamKey(String streamKey) {
        if(StringUtils.isBlank(streamKey)) {
            return -1;
        }
        Matcher matcher = SHARD_TAG_PATTERN.matcher(streamKey);
        if(!matcher.find()) {
            return -1;
        }
        try {
            return Integer.parseInt(matcher.group(1));
        } catch (NumberFormatException e) {
            return -1;
        }
    }
}
