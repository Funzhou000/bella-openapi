package com.ke.bella.openapi.billing.quota;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import com.ke.bella.openapi.db.repo.BillingOutboxRepo;
import com.ke.bella.openapi.tables.pojos.BillingOutboxEventDB;

/**
 * 基于真实 MySQL 8.0 的 Outbox 并发抢占、租约超时回收、ABA 防护与死信集成测试。
 */
public class BillingOutboxRelayIT {

    private static QuotaJdbcTestSupport support;

    private String runId;
    private QuotaJdbcTestSupport.MutableClock clock;
    private QuotaBillingProperties properties;

    @BeforeClass
    public static void setUpSupport() {
        support = new QuotaJdbcTestSupport(false);
    }

    @AfterClass
    public static void tearDownSupport() {
        if(support != null) {
            support.close();
        }
    }

    @Before
    public void setUp() {
        runId = UUID.randomUUID().toString().replace("-", "").substring(0, 8);
        clock = new QuotaJdbcTestSupport.MutableClock(Instant.parse("2026-12-24T06:00:00Z"), ZoneId.of("Asia/Shanghai"));
        properties = new QuotaBillingProperties();
        properties.getOutbox().setBatchSize(50);
        properties.getOutbox().setLeaseSeconds(120);
        properties.getOutbox().setMaxRetries(5);
    }

    @After
    public void tearDown() {
        if(support != null) {
            support.cleanupMySqlByRunId(runId);
        }
    }

    @Test
    public void testLeaseExpiryReclaim_AndAbaStaleWorkerGuard() {
        LocalDateTime t0 = LocalDateTime.now(clock).truncatedTo(ChronoUnit.SECONDS);
        String eventId = "evt-lease-" + runId;
        String aggId = "req-lease-" + runId;
        support.outboxRepo().insertIgnore(eventId, aggId, BillingOutboxRepo.EVENT_TYPE_BILLING_SETTLED,
                "{\"requestId\":\"" + aggId + "\"}", t0);

        // Worker A 抢占成功但停顿（GC / 宕机）
        List<BillingOutboxEventDB> claimedByA = support.transactionTemplate().execute(
                status -> support.outboxRepo().claimBatch(10, t0, 120));
        assertEquals(1, claimedByA.size());
        BillingOutboxEventDB staleA = claimedByA.get(0);
        assertEquals(BillingOutboxRepo.STATUS_PROCESSING, staleA.getStatus().byteValue());
        LocalDateTime oldLeaseAt = staleA.getNextRetryAt();

        // 租约过期前不可被重捞
        clock.advanceSeconds(119);
        AtomicInteger publishCount = new AtomicInteger(0);
        BillingOutboxRelayTask workerB = new BillingOutboxRelayTask(
                support.outboxRepo(),
                event -> publishCount.incrementAndGet(),
                support.transactionTemplate(),
                properties,
                clock);
        assertEquals(0, workerB.relayOnce().getClaimed());

        // 租约过期后 Worker B 捞回并成功投递置 SENT(1)
        clock.advanceSeconds(2);
        BillingOutboxRelayResult reclaimResult = workerB.relayOnce();
        assertEquals(1, reclaimResult.getClaimed());
        assertEquals(1, reclaimResult.getSent());
        assertEquals(1, publishCount.get());

        // 停顿后的 Worker A 醒来试图回写旧结果，必须被 ABA 乐观锁拦截
        assertFalse(support.outboxRepo().markSent(staleA.getId(), oldLeaseAt));
        assertFalse(support.outboxRepo().markFailed(staleA.getId(), oldLeaseAt, 1, t0.plusSeconds(300), "late error"));

        BillingOutboxEventDB finalRow = support.outboxRepo().findByEventId(eventId);
        assertEquals(BillingOutboxRepo.STATUS_SENT, finalRow.getStatus().byteValue());
        assertEquals("", finalRow.getLastError());
    }

    /**
     * 双线程并发抢占 100 条 {@code NEW(0)} 事件零重发验证（{@code FOR UPDATE SKIP LOCKED}）。
     */
    @Test
    public void testConcurrent2Threads_Claim100NewEvents_ZeroDuplicateDelivery() throws Exception {
        int totalEvents = 100;
        LocalDateTime t0 = LocalDateTime.now(clock).truncatedTo(ChronoUnit.SECONDS);
        for(int i = 0; i < totalEvents; i++) {
            String eventId = "evt-c100-" + i + "-" + runId;
            String aggId = "req-c100-" + i + "-" + runId;
            support.outboxRepo().insertIgnore(eventId, aggId, BillingOutboxRepo.EVENT_TYPE_BILLING_SETTLED,
                    "{\"requestId\":\"" + aggId + "\"}", t0);
        }

        ConcurrentHashMap<String, AtomicInteger> deliveredCounts = new ConcurrentHashMap<>();
        AtomicInteger totalDelivered = new AtomicInteger(0);
        AtomicInteger duplicateCount = new AtomicInteger(0);

        BillingOutboxPublisher publisher = event -> {
            // 模拟外部 HTTP/MQ 短暂 I/O 延迟，放大双线程并发抢占重叠窗口
            Thread.sleep(2L);
            totalDelivered.incrementAndGet();
            AtomicInteger count = deliveredCounts.computeIfAbsent(event.getEventId(), k -> new AtomicInteger(0));
            if(count.incrementAndGet() > 1) {
                duplicateCount.incrementAndGet();
            }
        };

        int workerCount = 2;
        ExecutorService pool = Executors.newFixedThreadPool(workerCount);
        CountDownLatch readyLatch = new CountDownLatch(workerCount);
        CountDownLatch startGate = new CountDownLatch(1);
        List<Future<Integer>> futures = new ArrayList<>(workerCount);

        try {
            for(int w = 0; w < workerCount; w++) {
                BillingOutboxRelayTask workerTask = new BillingOutboxRelayTask(
                        support.outboxRepo(),
                        publisher,
                        support.transactionTemplate(),
                        properties,
                        clock);
                futures.add(pool.submit(() -> {
                    readyLatch.countDown();
                    if(!startGate.await(10, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("startGate timeout");
                    }
                    int workerSent = 0;
                    while(true) {
                        BillingOutboxRelayResult res = workerTask.relayOnce(10);
                        if(res.getClaimed() == 0) {
                            break;
                        }
                        assertEquals(0, res.getFailed());
                        assertEquals(0, res.getDead());
                        assertEquals(0, res.getCasMissed());
                        workerSent += res.getSent();
                    }
                    return workerSent;
                }));
            }

            assertTrue("workers not ready in time", readyLatch.await(10, TimeUnit.SECONDS));
            startGate.countDown();

            int sent0 = futures.get(0).get(30, TimeUnit.SECONDS);
            int sent1 = futures.get(1).get(30, TimeUnit.SECONDS);

            assertEquals(totalEvents, sent0 + sent1);
            // 确保两个线程都真实参与了抢占投递，防止退化为单线程跑完的假并发测试
            assertTrue("expected both workers to claim events, got sent0=" + sent0 + ", sent1=" + sent1,
                    sent0 > 0 && sent1 > 0);
            assertEquals(totalEvents, totalDelivered.get());
            assertEquals(totalEvents, deliveredCounts.size());
            assertEquals(0, duplicateCount.get());

            for(int i = 0; i < totalEvents; i++) {
                String eventId = "evt-c100-" + i + "-" + runId;
                BillingOutboxEventDB row = support.outboxRepo().findByEventId(eventId);
                assertNotNull("missing outbox row for " + eventId, row);
                assertEquals(BillingOutboxRepo.STATUS_SENT, row.getStatus().byteValue());
                assertEquals(0, row.getRetryCount().intValue());
                assertEquals("", row.getLastError());
            }
        } finally {
            pool.shutdownNow();
        }
    }

    /**
     * 连续失败 5 次指数退避（5s → 30s → 120s → 600s）并最终转入 {@code DEAD(3)} 死信队列。
     */
    @Test
    public void testConsecutive5Failures_ExponentialBackoffAndDeadLetter() {
        LocalDateTime t0 = LocalDateTime.now(clock).truncatedTo(ChronoUnit.SECONDS);
        String eventId = "evt-dead-" + runId;
        String aggId = "req-dead-" + runId;
        support.outboxRepo().insertIgnore(eventId, aggId, BillingOutboxRepo.EVENT_TYPE_BILLING_SETTLED,
                "{\"requestId\":\"" + aggId + "\"}", t0);

        BillingOutboxRelayTask failingTask = new BillingOutboxRelayTask(
                support.outboxRepo(),
                event -> {
                    throw new RuntimeException("downstream 503");
                },
                support.transactionTemplate(),
                properties,
                clock);

        int[] expectedBackoffs = new int[] { 5, 30, 120, 600 };
        for(int attempt = 1; attempt <= expectedBackoffs.length; attempt++) {
            LocalDateTime attemptTime = LocalDateTime.now(clock).truncatedTo(ChronoUnit.SECONDS);
            int expectedBackoff = expectedBackoffs[attempt - 1];

            BillingOutboxRelayResult result = failingTask.relayOnce();
            assertEquals(1, result.getClaimed());
            assertEquals(0, result.getSent());
            assertEquals(1, result.getFailed());
            assertEquals(0, result.getDead());
            assertEquals(0, result.getCasMissed());

            BillingOutboxEventDB row = support.outboxRepo().findByEventId(eventId);
            assertNotNull(row);
            assertEquals(BillingOutboxRepo.STATUS_FAILED, row.getStatus().byteValue());
            assertEquals(attempt, row.getRetryCount().intValue());
            assertEquals(attemptTime.plusSeconds(expectedBackoff), row.getNextRetryAt());
            assertTrue(row.getLastError().contains("downstream 503"));

            // 退避到期前 1 秒不得提前捞取重试
            clock.advanceSeconds(expectedBackoff - 1);
            assertEquals(0, failingTask.relayOnce().getClaimed());

            // 再推进 1 秒恰好到达允许重试时刻
            clock.advanceSeconds(1);
        }

        // 第 5 次失败直接进入 DEAD(3)
        BillingOutboxRelayResult fifth = failingTask.relayOnce();
        assertEquals(1, fifth.getClaimed());
        assertEquals(0, fifth.getSent());
        assertEquals(0, fifth.getFailed());
        assertEquals(1, fifth.getDead());
        assertEquals(0, fifth.getCasMissed());

        BillingOutboxEventDB deadRow = support.outboxRepo().findByEventId(eventId);
        assertNotNull(deadRow);
        assertEquals(BillingOutboxRepo.STATUS_DEAD, deadRow.getStatus().byteValue());
        assertEquals(5, deadRow.getRetryCount().intValue());
        assertTrue(deadRow.getLastError().contains("downstream 503"));

        // 进入 DEAD 后即使推进 1 天也不再被自动捞取
        clock.advanceSeconds(86_400L);
        assertEquals(0, failingTask.relayOnce().getClaimed());
    }
}
