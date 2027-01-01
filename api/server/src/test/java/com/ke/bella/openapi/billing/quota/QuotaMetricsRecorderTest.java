package com.ke.bella.openapi.billing.quota;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.Before;
import org.junit.Test;

import com.ke.bella.openapi.billing.quota.QuotaCircuitBreaker.Permit;
import com.ke.bella.openapi.billing.quota.QuotaCircuitBreaker.State;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

/**
 * {@link QuotaMetricsRecorder} 单元测试（覆盖 RFC-001 V1.1 §7.3 全部 8 行监控契约与空安全 no-op）。
 */
public class QuotaMetricsRecorderTest {

    private SimpleMeterRegistry registry;
    private QuotaBillingProperties properties;
    private QuotaMetricsRecorder recorder;

    @Before
    public void setUp() {
        registry = new SimpleMeterRegistry();
        properties = new QuotaBillingProperties();
        recorder = new QuotaMetricsRecorder(registry);
    }

    @Test
    public void recordsFreezeLatencyAndAllFreezeResultTags() {
        recorder.recordFreezeLatency(QuotaMode.ENFORCE, TimeUnit.MILLISECONDS.toNanos(2));
        recorder.recordFreezeLatency(QuotaMode.SHADOW, TimeUnit.MILLISECONDS.toNanos(5));

        Timer enforceTimer = registry.find(QuotaMetricsRecorder.METRIC_FREEZE_LATENCY)
                .tag("mode", "enforce").timer();
        Timer shadowTimer = registry.find(QuotaMetricsRecorder.METRIC_FREEZE_LATENCY)
                .tag("mode", "shadow").timer();
        assertNotNull(enforceTimer);
        assertNotNull(shadowTimer);
        assertEquals(1L, enforceTimer.count());
        assertEquals(1L, shadowTimer.count());

        String[] results = new String[] {
                QuotaMetricsRecorder.RESULT_OK,
                QuotaMetricsRecorder.RESULT_INSUFFICIENT,
                QuotaMetricsRecorder.RESULT_NEED_INIT,
                QuotaMetricsRecorder.RESULT_INFRA_ERROR,
                QuotaMetricsRecorder.RESULT_FALLBACK_OPEN,
                QuotaMetricsRecorder.RESULT_FALLBACK_CLOSED
        };
        for (String result : results) {
            recorder.recordFreezeResult(result);
            Counter counter = registry.find(QuotaMetricsRecorder.METRIC_FREEZE_TOTAL)
                    .tag("result", result).counter();
            assertNotNull("Missing counter for result=" + result, counter);
            assertEquals(1.0d, counter.count(), 0.0001d);
        }
    }

    @Test
    public void circuitBreakerGaugeTracksClosedOpenHalfOpenClosedTransitions() {
        AtomicLong nowMs = new AtomicLong(1_700_000_000_000L);
        Clock mutableClock = new Clock() {
            @Override
            public ZoneOffset getZone() {
                return ZoneOffset.UTC;
            }

            @Override
            public Clock withZone(java.time.ZoneId zone) {
                return this;
            }

            @Override
            public Instant instant() {
                return Instant.ofEpochMilli(nowMs.get());
            }

            @Override
            public long millis() {
                return nowMs.get();
            }
        };
        QuotaCircuitBreaker cb = new QuotaCircuitBreaker(properties, mutableClock);
        recorder.bindCircuitBreaker(cb);
        // 重复绑定同 cluster 幂等跳过
        recorder.bindCircuitBreaker(cb);

        Gauge gauge = registry.find(QuotaMetricsRecorder.METRIC_CIRCUIT_BREAKER_OPEN)
                .tag("cluster", "default").gauge();
        assertNotNull(gauge);
        assertEquals(0.0d, gauge.value(), 0.0001d);

        for (int i = 0; i < 20; i++) {
            cb.recordInfraFailure(cb.tryAcquire());
        }
        assertEquals(State.OPEN, cb.getState());
        assertEquals(1.0d, gauge.value(), 0.0001d);

        nowMs.addAndGet(30_000L);
        Permit[] probes = new Permit[5];
        for (int i = 0; i < 5; i++) {
            probes[i] = cb.tryAcquire();
        }
        assertEquals(State.HALF_OPEN, cb.getState());
        assertEquals(1.0d, gauge.value(), 0.0001d);

        for (int i = 0; i < 5; i++) {
            cb.recordSuccess(probes[i], 5L);
        }
        assertEquals(State.CLOSED, cb.getState());
        assertEquals(0.0d, gauge.value(), 0.0001d);
    }

    @Test
    public void recordsReconcileOutboxStreamPendingAndZombieMetrics() {
        recorder.recordReconcileInternalDiff("2026-12", 3L);
        Gauge diffGauge = registry.find(QuotaMetricsRecorder.METRIC_RECONCILE_INTERNAL_DIFF)
                .tag("month", "2026-12").gauge();
        assertNotNull(diffGauge);
        assertEquals(3.0d, diffGauge.value(), 0.0001d);
        recorder.recordReconcileInternalDiff("2026-12", 0L);
        assertEquals(0.0d, diffGauge.value(), 0.0001d);

        recorder.recordOutboxDead("BILLING_SETTLED");
        Counter deadCounter = registry.find(QuotaMetricsRecorder.METRIC_OUTBOX_DEAD_TOTAL)
                .tag("event_type", "BILLING_SETTLED").counter();
        assertNotNull(deadCounter);
        assertEquals(1.0d, deadCounter.count(), 0.0001d);

        recorder.recordStreamPending(7, 42L);
        Gauge pendingGauge = registry.find(QuotaMetricsRecorder.METRIC_STREAM_PENDING)
                .tag("shard", "7").gauge();
        assertNotNull(pendingGauge);
        assertEquals(42.0d, pendingGauge.value(), 0.0001d);

        recorder.recordStreamPendingForKey("quota:{q:7}:commit:stream", 5L);
        assertEquals(5.0d, pendingGauge.value(), 0.0001d);
        assertEquals(7, QuotaMetricsRecorder.extractShardFromStreamKey("quota:{q:7}:commit:stream"));
        assertEquals(-1, QuotaMetricsRecorder.extractShardFromStreamKey("invalid-key"));

        recorder.recordZombieReclaimed(3);
        recorder.recordZombieReclaimed(3);
        Counter zombieCounter = registry.find(QuotaMetricsRecorder.METRIC_ZOMBIE_RECLAIMED_TOTAL)
                .tag("shard", "3").counter();
        assertNotNull(zombieCounter);
        assertEquals(2.0d, zombieCounter.count(), 0.0001d);
    }

    @Test
    public void noopRecorderHandlesAllCallsSafely() {
        QuotaMetricsRecorder noop = QuotaMetricsRecorder.noop();
        noop.bindCircuitBreaker(new QuotaCircuitBreaker(properties));
        noop.recordFreezeLatency(QuotaMode.ENFORCE, 100L);
        noop.recordFreezeResult(QuotaMetricsRecorder.RESULT_OK);
        noop.recordReconcileInternalDiff("2026-12", 1L);
        noop.recordOutboxDead("BILLING_SETTLED");
        noop.recordStreamPending(0, 10L);
        noop.recordStreamPendingForKey("quota:{q:0}:commit:stream", 0L);
        noop.recordZombieReclaimed(0);
    }
}
