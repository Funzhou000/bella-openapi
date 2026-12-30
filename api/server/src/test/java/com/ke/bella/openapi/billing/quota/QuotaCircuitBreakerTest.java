package com.ke.bella.openapi.billing.quota;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.Before;
import org.junit.Test;

import com.ke.bella.openapi.billing.quota.QuotaCircuitBreaker.Permit;
import com.ke.bella.openapi.billing.quota.QuotaCircuitBreaker.State;

/**
 * {@link QuotaCircuitBreaker} 确定性单元测试（基于 {@link MutableClock}，零 {@code Thread.sleep}）。
 */
public class QuotaCircuitBreakerTest {

    private QuotaBillingProperties properties;
    private MutableClock clock;
    private QuotaCircuitBreaker circuitBreaker;

    @Before
    public void setUp() {
        properties = new QuotaBillingProperties();
        clock = new MutableClock(1_700_000_000_000L);
        circuitBreaker = new QuotaCircuitBreaker(properties, clock);
    }

    @Test
    public void disabledBreakerAlwaysBypassesAndStaysClosed() {
        properties.getCircuitBreaker().setEnabled(false);

        Permit permit = circuitBreaker.tryAcquire();
        assertEquals(Permit.Type.BYPASSED_DISABLED, permit.getType());
        assertTrue(permit.isAllowed());
        assertFalse(permit.isTracked());

        for (int i = 0; i < 30; i++) {
            circuitBreaker.recordInfraFailure(Permit.NORMAL);
        }
        assertEquals(State.CLOSED, circuitBreaker.getState());
        assertFalse(circuitBreaker.isDegraded());
    }

    @Test
    public void exactFivePercentErrorRateDoesNotTripAndOldWindowExpiresAfter10s() {
        // 19 成功 + 1 失败 = 20 样本，错误率严格等于 5.0%（阈值 > 5%），不应跳闸
        for (int i = 0; i < 19; i++) {
            Permit p = circuitBreaker.tryAcquire();
            circuitBreaker.recordSuccess(p, 5L);
        }
        circuitBreaker.recordInfraFailure(circuitBreaker.tryAcquire());
        assertEquals(State.CLOSED, circuitBreaker.getState());

        // 推进 11s 超过 10s 滑动窗口，旧失败桶过期，再来 19 成功 + 1 失败仍应保持 CLOSED
        clock.advanceSeconds(11L);
        for (int i = 0; i < 19; i++) {
            Permit p = circuitBreaker.tryAcquire();
            circuitBreaker.recordSuccess(p, 5L);
        }
        circuitBreaker.recordInfraFailure(circuitBreaker.tryAcquire());
        assertEquals(State.CLOSED, circuitBreaker.getState());
    }

    @Test
    public void halfOpenTimeoutResetsStuckProbesBackToOpen() {
        for (int i = 0; i < 20; i++) {
            circuitBreaker.recordInfraFailure(circuitBreaker.tryAcquire());
        }
        assertEquals(State.OPEN, circuitBreaker.getState());

        // 冷却 30s 后进入 HALF_OPEN 发放第 1 个探针，但模拟线程异常未归还结果
        clock.advanceSeconds(30L);
        Permit stuckProbe = circuitBreaker.tryAcquire();
        assertEquals(State.HALF_OPEN, circuitBreaker.getState());
        assertEquals(Permit.Type.HALF_OPEN_PROBE, stuckProbe.getType());

        // 再过 30s 仍未收齐 5 个探针结果 -> 下次 tryAcquire 应超时打回 OPEN 并拒绝放行
        clock.advanceSeconds(30L);
        long prevGen = circuitBreaker.getCycleGen();
        Permit afterTimeout = circuitBreaker.tryAcquire();
        assertEquals(State.OPEN, circuitBreaker.getState());
        assertEquals(Permit.Type.REJECTED_OPEN, afterTimeout.getType());
        assertTrue(circuitBreaker.getCycleGen() > prevGen);
    }

    /**
     * 验证 10s 窗口内达到最小样本数（20）且错误率严格 > 5% 时触发 CLOSED -> OPEN 跳闸；
     * 例如 17 成功 + 3 失败（15% 错误率），未达到连续 20 次失败也能准确按错误率跳闸。
     */
    @Test
    public void closedTripsWhenErrorRateExceeds5PercentAtMinSamples() {
        // 前 19 个样本：17 成功 + 2 失败（错误率 10.5% > 5%，但未达 minSamples=20 不应跳闸）
        for (int i = 0; i < 19; i++) {
            if(i < 17) {
                circuitBreaker.recordSuccess(circuitBreaker.tryAcquire(), 5L);
            } else {
                circuitBreaker.recordInfraFailure(circuitBreaker.tryAcquire());
            }
        }
        assertEquals(State.CLOSED, circuitBreaker.getState());
        assertFalse(circuitBreaker.isDegraded());

        // 第 20 个样本失败：total=20, failures=3 (15% > 5%)，连续失败仅 3 次仍按错误率准确跳闸
        circuitBreaker.recordInfraFailure(circuitBreaker.tryAcquire());
        assertEquals(State.OPEN, circuitBreaker.getState());
        assertTrue(circuitBreaker.isDegraded());
        assertEquals(Permit.Type.REJECTED_OPEN, circuitBreaker.tryAcquire().getType());
    }

    /**
     * 验证两种跳闸路径：
     * 1) 连续基础设施失败达 20 次（即使与早期成功混合）触发 OPEN；
     * 2) 调用 {@code recordSuccess(permit, 201L)}（超过 timeoutMs=200）会被判定为慢调用失败，
     *    连续 20 次或超错误率阈值后同样触发 OPEN（而 {@code 200L} 边界仍记成功）。
     */
    @Test
    public void closedTripsOnConsecutiveFailuresAndSlowCallsOver200ms() {
        // 1000 次成功后连续 20 次失败（稀释后错误率 < 5%，仍必须按连续失败跳闸）
        for (int i = 0; i < 1000; i++) {
            circuitBreaker.recordSuccess(circuitBreaker.tryAcquire(), 5L);
        }
        for (int i = 0; i < 20; i++) {
            circuitBreaker.recordInfraFailure(circuitBreaker.tryAcquire());
            if(i <= 18) {
                assertEquals(State.CLOSED, circuitBreaker.getState());
                assertFalse(circuitBreaker.isDegraded());
            } else {
                assertEquals(State.OPEN, circuitBreaker.getState());
                assertTrue(circuitBreaker.isDegraded());
            }
        }

        // 慢调用超 200ms 计失败，200ms 边界仍记成功并清零连续失败
        circuitBreaker.reset();
        circuitBreaker.recordSuccess(circuitBreaker.tryAcquire(), 201L);
        assertEquals(1, circuitBreaker.getConsecutiveFailures());
        circuitBreaker.recordSuccess(circuitBreaker.tryAcquire(), 200L);
        assertEquals(0, circuitBreaker.getConsecutiveFailures());
        assertEquals(State.CLOSED, circuitBreaker.getState());

        circuitBreaker.reset();
        for (int i = 0; i < 20; i++) {
            circuitBreaker.recordSuccess(circuitBreaker.tryAcquire(), 201L);
            if(i <= 18) {
                assertEquals(State.CLOSED, circuitBreaker.getState());
            } else {
                assertEquals(State.OPEN, circuitBreaker.getState());
                assertTrue(circuitBreaker.isDegraded());
            }
        }
    }

    /**
     * 验证 OPEN 冷却 30s（29999ms 仍 REJECTED，30000ms 进入 HALF_OPEN）后：
     * 1) 连续 tryAcquire() 仅精确放行 5 个 HALF_OPEN_PROBE，第 6/7 次立刻返回 REJECTED_OPEN；
     * 2) 5 个探针全部在 <= 200ms 内 recordSuccess 后，状态恢复 CLOSED、degraded=false、连续失败清零，
     *    且普通请求恢复为 CLOSED_NORMAL。
     */
    @Test
    public void openCooldownToHalfOpenAllowsExactly5ProbesAndRecoversToClosed() {
        // 1. 先连喂 20 次失败，让熔断器进入 OPEN
        for (int i = 0; i < 20; i++) {
            circuitBreaker.recordInfraFailure(circuitBreaker.tryAcquire());
        }
        assertEquals(State.OPEN, circuitBreaker.getState());

        // 2. 推进 29,999ms（差 1ms 没满 30s）：依然 OPEN，tryAcquire 返回 REJECTED_OPEN
        clock.advanceMillis(29_999L);
        assertEquals(Permit.Type.REJECTED_OPEN, circuitBreaker.tryAcquire().getType());
        assertEquals(State.OPEN, circuitBreaker.getState());

        // 3. 再推进 1ms（刚好 30,000ms）：连领 5 个探针，全部是 HALF_OPEN_PROBE
        clock.advanceMillis(1L);
        Permit[] probes = new Permit[5];
        for (int i = 0; i < 5; i++) {
            probes[i] = circuitBreaker.tryAcquire();
            assertEquals(Permit.Type.HALF_OPEN_PROBE, probes[i].getType());
            assertEquals(State.HALF_OPEN, circuitBreaker.getState());
        }

        // 4. 名额已满：第 6、7 次并发请求必须立刻被拒
        assertEquals(Permit.Type.REJECTED_OPEN, circuitBreaker.tryAcquire().getType());
        assertEquals(Permit.Type.REJECTED_OPEN, circuitBreaker.tryAcquire().getType());

        // 5. 前 4 个探针成功仍保持 HALF_OPEN；第 5 个探针成功恢复 CLOSED 并清零连续失败
        for (int i = 0; i < 4; i++) {
            circuitBreaker.recordSuccess(probes[i], 10L);
            assertEquals(State.HALF_OPEN, circuitBreaker.getState());
            assertTrue(circuitBreaker.isDegraded());
        }
        circuitBreaker.recordSuccess(probes[4], 10L);
        assertEquals(State.CLOSED, circuitBreaker.getState());
        assertFalse(circuitBreaker.isDegraded());
        assertEquals(0, circuitBreaker.getConsecutiveFailures());
        assertEquals(Permit.Type.CLOSED_NORMAL, circuitBreaker.tryAcquire().getType());
    }

    /**
     * 验证代际防污染与半开失败回退：
     * 1) 第 1 轮 HALF_OPEN 放行 probe1 与 probe2（同一 cycleGen）；
     * 2) probe1 失败 -> 立刻打回 OPEN 并递增 cycleGen（冷却期内 tryAcquire 返回 REJECTED_OPEN）；
     * 3) 再冷却 30s 进入第 2 轮 HALF_OPEN，放行 newProbe1；
     * 4) 滞留的旧 probe2 调用 recordSuccess 与 recordInfraFailure 均被静默忽略，
     *    既不能提前凑满 5 成功切回 CLOSED，也不能误打回 OPEN。
     */
    @Test
    public void halfOpenFailureTripsBackToOpenAndIgnoresStaleProbesFromPreviousCycle() {
        // 1. 先连喂 20 次失败进入 OPEN，再推进 30s
        for (int i = 0; i < 20; i++) {
            circuitBreaker.recordInfraFailure(circuitBreaker.tryAcquire());
        }
        clock.advanceSeconds(30L);

        // 2. 第 1 轮 HALF_OPEN 领走两个探针 probe1、probe2（同一代 cycleGen）
        Permit probe1 = circuitBreaker.tryAcquire();
        Permit probe2 = circuitBreaker.tryAcquire();
        assertEquals(State.HALF_OPEN, circuitBreaker.getState());
        assertEquals(probe1.getCycleGen(), probe2.getCycleGen());

        // 3. probe1 失败 -> 立刻打回 OPEN，cycleGen 递增，此时 tryAcquire 被拒
        circuitBreaker.recordInfraFailure(probe1);
        assertEquals(State.OPEN, circuitBreaker.getState());
        assertTrue(circuitBreaker.getCycleGen() > probe1.getCycleGen());
        assertEquals(Permit.Type.REJECTED_OPEN, circuitBreaker.tryAcquire().getType());

        // 4. 再推进 30s 进入第 2 轮 HALF_OPEN，领走新探针 newProbe1（代际严格大于旧 probe2）
        clock.advanceSeconds(30L);
        Permit newProbe1 = circuitBreaker.tryAcquire();
        assertEquals(State.HALF_OPEN, circuitBreaker.getState());
        assertTrue(newProbe1.getCycleGen() > probe2.getCycleGen());

        // 5. 滞留旧探针 probe2 跨代干扰测试：
        //    (a) 连续用旧 probe2 调 5 次 recordSuccess -> 仍是 HALF_OPEN 且成功数为 0（绝不提前误合闸）
        //    (b) 再用旧 probe2 调 1 次 recordInfraFailure -> 仍是 HALF_OPEN 且代际不变（绝不误打回 OPEN）
        for (int i = 0; i < 5; i++) {
            circuitBreaker.recordSuccess(probe2, 5L);
            assertEquals(State.HALF_OPEN, circuitBreaker.getState());
            assertEquals(0, circuitBreaker.getHalfOpenSuccesses());
        }
        circuitBreaker.recordInfraFailure(probe2);
        assertEquals(State.HALF_OPEN, circuitBreaker.getState());
        assertEquals(newProbe1.getCycleGen(), circuitBreaker.getCycleGen());
    }

    @Test
    public void concurrentHalfOpenAcquireGrantsExactlyFiveProbes() throws Exception {
        for (int i = 0; i < 20; i++) {
            circuitBreaker.recordInfraFailure(circuitBreaker.tryAcquire());
        }
        assertEquals(State.OPEN, circuitBreaker.getState());
        clock.advanceSeconds(30L);

        int threads = 32;
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger probeCount = new AtomicInteger();
        AtomicInteger rejectedCount = new AtomicInteger();
        Set<Long> probeCycleGens = ConcurrentHashMap.newKeySet();
        List<Future<?>> futures = new ArrayList<>(threads);
        try {
            for (int i = 0; i < threads; i++) {
                futures.add(executor.submit(() -> {
                    ready.countDown();
                    try {
                        start.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException(e);
                    }
                    Permit permit = circuitBreaker.tryAcquire();
                    if(permit.getType() == Permit.Type.HALF_OPEN_PROBE) {
                        probeCount.incrementAndGet();
                        probeCycleGens.add(permit.getCycleGen());
                    } else if(permit.getType() == Permit.Type.REJECTED_OPEN) {
                        rejectedCount.incrementAndGet();
                    }
                }));
            }
            assertTrue(ready.await(5, TimeUnit.SECONDS));
            start.countDown();
            for (Future<?> future : futures) {
                future.get(5, TimeUnit.SECONDS);
            }
        } finally {
            executor.shutdownNow();
        }

        assertEquals(State.HALF_OPEN, circuitBreaker.getState());
        assertEquals(5, probeCount.get());
        assertEquals(27, rejectedCount.get());
        assertEquals(1, probeCycleGens.size());
        assertEquals(5, circuitBreaker.getHalfOpenIssued());
    }

    static final class MutableClock extends Clock {
        private final AtomicLong currentMs;
        private final ZoneId zone;

        MutableClock(long initialMs) {
            this(initialMs, ZoneOffset.UTC);
        }

        private MutableClock(long initialMs, ZoneId zone) {
            this.currentMs = new AtomicLong(initialMs);
            this.zone = zone;
        }

        void advanceMillis(long deltaMs) {
            currentMs.addAndGet(deltaMs);
        }

        void advanceSeconds(long deltaSeconds) {
            currentMs.addAndGet(deltaSeconds * 1000L);
        }

        @Override
        public ZoneId getZone() {
            return zone;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return new MutableClock(currentMs.get(), zone);
        }

        @Override
        public Instant instant() {
            return Instant.ofEpochMilli(currentMs.get());
        }

        @Override
        public long millis() {
            return currentMs.get();
        }
    }
}
