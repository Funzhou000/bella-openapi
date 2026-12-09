package com.ke.bella.openapi.protocol.cost;

import org.jooq.exception.DataAccessException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataIntegrityViolationException;

import java.math.BigDecimal;
import java.sql.DataTruncation;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class CostCounterTest {

    @Test
    public void shouldNotLoseCostUnderConcurrentDeltaAndFlush() throws Exception {
        final AtomicReference<BigDecimal> recordedTotal = new AtomicReference<>(BigDecimal.ZERO);
        final AtomicBoolean producing = new AtomicBoolean(true);
        final AtomicInteger concurrentFlushes = new AtomicInteger(0);
        final CountDownLatch phase1Flushed = new CountDownLatch(1);
        final AtomicBoolean phase2Started = new AtomicBoolean(false);
        final CountDownLatch phase2Flushed = new CountDownLatch(1);
        final CostCounter costCounter = new CostCounter((apikey, month, cost) -> {
            recordedTotal.accumulateAndGet(cost, BigDecimal::add);
            if(producing.get()) {
                concurrentFlushes.incrementAndGet();
                phase1Flushed.countDown();
                if(phase2Started.get()) {
                    phase2Flushed.countDown();
                }
            }
        });

        final int producerThreads = 8;
        final int deltasPerThread = 20000;
        final int checkpoint1 = deltasPerThread / 3;
        final int checkpoint2 = (deltasPerThread * 2) / 3;
        final String apikey = "ak-concurrent-loss-test";
        final CountDownLatch startLatch = new CountDownLatch(1);

        ExecutorService pool = Executors.newFixedThreadPool(producerThreads + 1);
        boolean terminated;
        try {
            List<Future<?>> producers = new ArrayList<>();
            for(int i = 0; i < producerThreads; i++) {
                producers.add(pool.submit(() -> {
                    awaitQuietly(startLatch);
                    for(int j = 0; j < deltasPerThread; j++) {
                        costCounter.delta(apikey, BigDecimal.ONE);
                        if(j == checkpoint1) {
                            awaitWithinTimeout(phase1Flushed, "Timed out waiting for first concurrent flush");
                            phase2Started.set(true);
                        } else if(j == checkpoint2) {
                            awaitWithinTimeout(phase2Flushed, "Timed out waiting for second concurrent flush");
                        } else if((j & 511) == 0) {
                            Thread.yield();
                        }
                    }
                }));
            }

            Future<?> flusher = pool.submit(() -> {
                awaitQuietly(startLatch);
                while(producing.get()) {
                    costCounter.flush();
                }
            });

            startLatch.countDown();
            for(Future<?> future : producers) {
                future.get(30, TimeUnit.SECONDS);
            }
            producing.set(false);
            flusher.get(30, TimeUnit.SECONDS);
        } finally {
            pool.shutdownNow();
            terminated = pool.awaitTermination(5, TimeUnit.SECONDS);
        }
        Assertions.assertTrue(terminated, "Executor pool did not terminate in time");

        // Final flush to drain any remaining cost
        costCounter.flush();

        Assertions.assertTrue(concurrentFlushes.get() >= 2,
                "Expected multiple flushes to overlap with concurrent delta calls, got: " + concurrentFlushes.get());

        BigDecimal expected = BigDecimal.valueOf((long) producerThreads * deltasPerThread);
        Assertions.assertEquals(0, expected.compareTo(recordedTotal.get()),
                "Lost cost during concurrent delta/flush! expected=" + expected + ", actual=" + recordedTotal.get());
    }

    @Test
    public void shouldRollbackFailedKeyAndContinueFlushingOtherKeys() {
        final Map<String, BigDecimal> persisted = new ConcurrentHashMap<>();
        final AtomicBoolean failFirstAk = new AtomicBoolean(true);
        final AtomicReference<CostCounter> counterRef = new AtomicReference<>();

        CostCounter.CostRecorder recorder = (apikey, month, cost) -> {
            if("ak-fail".equals(apikey) && failFirstAk.compareAndSet(true, false)) {
                // Simulate a concurrent delta arriving while the failed flush is in flight
                counterRef.get().delta("ak-fail", new BigDecimal("4.5000"));
                throw new RuntimeException("Simulated transient DB error");
            }
            persisted.merge(apikey, cost, BigDecimal::add);
        };

        CostCounter costCounter = new CostCounter(recorder);
        counterRef.set(costCounter);

        costCounter.delta("ak-fail", new BigDecimal("10.5000"));
        costCounter.delta("ak-ok", new BigDecimal("20.2500"));

        // First flush: ak-fail throws, ak-ok must still be persisted, and ak-fail must be rolled back
        Assertions.assertDoesNotThrow(costCounter::flush);
        Assertions.assertNotNull(persisted.get("ak-ok"), "Other keys must still be flushed when one key fails");
        Assertions.assertEquals(0, new BigDecimal("20.2500").compareTo(persisted.get("ak-ok")));
        Assertions.assertNull(persisted.get("ak-fail"));

        // Second flush: DB recovered, ak-fail should persist rolled-back (10.5) + concurrent delta (4.5) = 15.0
        costCounter.flush();
        Assertions.assertNotNull(persisted.get("ak-fail"), "Rolled-back cost must be flushed on retry");
        Assertions.assertEquals(0, new BigDecimal("15.0000").compareTo(persisted.get("ak-fail")));
        Assertions.assertEquals(0, new BigDecimal("20.2500").compareTo(persisted.get("ak-ok")));
    }

    @Test
    public void shouldHandleEdgeCasesNegativeCostsAndRepeatedFlushIdempotently() {
        AtomicInteger callCount = new AtomicInteger(0);
        Map<String, BigDecimal> persisted = new ConcurrentHashMap<>();
        CostCounter costCounter = new CostCounter((apikey, month, cost) -> {
            callCount.incrementAndGet();
            persisted.merge(apikey, cost, BigDecimal::add);
        });

        // Empty flush
        costCounter.flush();
        Assertions.assertEquals(0, callCount.get());

        // Null / blank / zero / negative inputs should be safely ignored
        costCounter.delta(null, BigDecimal.ONE);
        costCounter.delta("", BigDecimal.ONE);
        costCounter.delta("   ", BigDecimal.ONE);
        costCounter.delta("ak-edge", null);
        costCounter.delta("ak-edge", BigDecimal.ZERO);
        costCounter.delta("ak-edge", new BigDecimal("0.0000"));
        costCounter.delta("ak-edge", new BigDecimal("-1.0000"));
        costCounter.delta("ak-edge", new BigDecimal("-0.0001"));
        costCounter.flush();
        Assertions.assertEquals(0, callCount.get());

        // Negative delta must not deduct from an existing positive balance
        costCounter.delta("ak-no-deduct", new BigDecimal("5.0000"));
        costCounter.delta("ak-no-deduct", new BigDecimal("-3.0000"));
        costCounter.flush();
        Assertions.assertEquals(1, callCount.get());
        Assertions.assertEquals(0, new BigDecimal("5.0000").compareTo(persisted.get("ak-no-deduct")));

        // High-precision accumulation + repeated flush should not double-record
        for(int i = 0; i < 1000; i++) {
            costCounter.delta("ak-precision", new BigDecimal("0.0001"));
        }
        costCounter.flush();
        costCounter.flush();

        Assertions.assertEquals(2, callCount.get());
        Assertions.assertEquals(0, new BigDecimal("0.1000").compareTo(persisted.get("ak-precision")));
    }

    @Test
    public void shouldDropNonTransientPoisonPillWithoutInfiniteRetryOrTrippingBreaker() {
        AtomicInteger poisonAttempts = new AtomicInteger(0);
        Map<String, BigDecimal> persisted = new ConcurrentHashMap<>();

        CostCounter costCounter = new CostCounter((apikey, month, cost) -> {
            if("ak-poison-spring".equals(apikey)) {
                poisonAttempts.incrementAndGet();
                throw new DataIntegrityViolationException("Data too long for column 'ak_code'");
            }
            if("ak-poison-jooq".equals(apikey)) {
                poisonAttempts.incrementAndGet();
                throw new DataAccessException("SQL error", new DataTruncation(1, true, false, 128, 64));
            }
            if("ak-poison-sqlstate".equals(apikey)) {
                poisonAttempts.incrementAndGet();
                throw new DataAccessException("Numeric overflow", new SQLException("Out of range", "22003", 1264));
            }
            if("ak-poison-arg".equals(apikey)) {
                poisonAttempts.incrementAndGet();
                throw new IllegalArgumentException("Invalid akCode");
            }
            persisted.merge(apikey, cost, BigDecimal::add);
        }, 2);

        costCounter.delta("ak-poison-spring", BigDecimal.ONE);
        costCounter.delta("ak-poison-jooq", BigDecimal.ONE);
        costCounter.delta("ak-poison-sqlstate", BigDecimal.ONE);
        costCounter.delta("ak-poison-arg", BigDecimal.ONE);
        costCounter.delta("ak-valid-1", new BigDecimal("12.3400"));
        costCounter.delta("ak-valid-2", new BigDecimal("56.7800"));

        costCounter.flush();

        Assertions.assertEquals(4, poisonAttempts.get(), "Each poison pill should be attempted once");
        Assertions.assertEquals(0, new BigDecimal("12.3400").compareTo(persisted.get("ak-valid-1")));
        Assertions.assertEquals(0, new BigDecimal("56.7800").compareTo(persisted.get("ak-valid-2")));

        // Subsequent flush must not retry dropped poison pills
        costCounter.flush();
        Assertions.assertEquals(4, poisonAttempts.get(), "Dropped poison pills must not be retried");
    }

    @Test
    public void shouldFailFastAfterConsecutiveTransientFailuresAndPreserveRemainingKeys() {
        AtomicBoolean dbDown = new AtomicBoolean(true);
        AtomicInteger attemptsDuringOutage = new AtomicInteger(0);
        Map<String, BigDecimal> persisted = new ConcurrentHashMap<>();

        CostCounter costCounter = new CostCounter((apikey, month, cost) -> {
            if(dbDown.get()) {
                attemptsDuringOutage.incrementAndGet();
                throw new DataAccessException("Connection timeout",
                        new SQLTransientConnectionException("HikariPool connection timeout", "08S01"));
            }
            persisted.merge(apikey, cost, BigDecimal::add);
        }, 3);

        int totalKeys = 10;
        for(int i = 0; i < totalKeys; i++) {
            costCounter.delta("ak-outage-" + i, BigDecimal.valueOf(i + 1));
        }

        // DB is down: must abort after 3 consecutive transient failures instead of trying all 10 keys
        costCounter.flush();
        Assertions.assertEquals(3, attemptsDuringOutage.get(),
                "Flush should circuit-break after 3 consecutive transient failures");
        Assertions.assertTrue(persisted.isEmpty());

        // DB recovers: all 10 keys (3 rolled back + 7 untouched) must be flushed accurately
        dbDown.set(false);
        costCounter.flush();

        Assertions.assertEquals(totalKeys, persisted.size());
        for(int i = 0; i < totalKeys; i++) {
            Assertions.assertEquals(0, BigDecimal.valueOf(i + 1).compareTo(persisted.get("ak-outage-" + i)));
        }
    }

    @Test
    public void shouldResetConsecutiveFailureCounterOnSuccessAndClassifyTransientSqlErrors() {
        Assertions.assertFalse(CostCounter.isNonTransientDataException(
                new DataAccessException("Deadlock", new SQLException("Deadlock found", "40001", 1213))));
        Assertions.assertFalse(CostCounter.isNonTransientDataException(
                new DataAccessException("Conn lost", new SQLTransientConnectionException("Timeout", "08S01"))));
        Assertions.assertTrue(CostCounter.isNonTransientDataException(
                new DataIntegrityViolationException("constraint violation")));
        Assertions.assertTrue(CostCounter.isNonTransientDataException(
                new DataAccessException("Truncation", new DataTruncation(1, true, false, 100, 64))));

        // Intermittent failures with successes in between should not trip a threshold of 2
        AtomicInteger callSeq = new AtomicInteger(0);
        Map<String, BigDecimal> persisted = new ConcurrentHashMap<>();
        CostCounter costCounter = new CostCounter((apikey, month, cost) -> {
            int seq = callSeq.incrementAndGet();
            if(seq == 1 || seq == 3) {
                throw new RuntimeException("Intermittent transient glitch");
            }
            persisted.merge(apikey, cost, BigDecimal::add);
        }, 2);

        costCounter.delta("ak-1", BigDecimal.ONE);
        costCounter.delta("ak-2", BigDecimal.ONE);
        costCounter.delta("ak-3", BigDecimal.ONE);
        costCounter.delta("ak-4", BigDecimal.ONE);

        costCounter.flush();
        Assertions.assertEquals(4, callSeq.get(), "Intermittent single failures should not trip threshold=2");
        Assertions.assertEquals(2, persisted.size());

        // Second flush drains the 2 rolled-back keys
        costCounter.flush();
        Assertions.assertEquals(4, persisted.size());
    }

    @Test
    public void shouldRejectInvalidConstructorArguments() {
        Assertions.assertThrows(NullPointerException.class, () -> new CostCounter(null));
        Assertions.assertThrows(NullPointerException.class, () -> new CostCounter(null, 3));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new CostCounter((ak, month, cost) -> {}, 0));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new CostCounter((ak, month, cost) -> {}, -1));
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
    }

    private static void awaitWithinTimeout(CountDownLatch latch, String message) {
        try {
            Assertions.assertTrue(latch.await(10, TimeUnit.SECONDS), message);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
    }
}
