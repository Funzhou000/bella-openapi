package com.ke.bella.openapi.billing.quota;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.redisson.api.RStream;
import org.redisson.api.StreamMessageId;
import org.redisson.api.stream.StreamAddArgs;
import org.redisson.api.stream.StreamReadGroupArgs;
import org.redisson.client.codec.StringCodec;

import com.ke.bella.openapi.db.repo.ApikeyCostLedgerRepo;
import com.ke.bella.openapi.db.repo.BillingOutboxRepo;
import com.ke.bella.openapi.db.repo.QuotaReconcileDiffRepo;
import com.ke.bella.openapi.tables.pojos.ApikeyCostLedgerDB;
import com.ke.bella.openapi.tables.pojos.QuotaReconcileDiffDB;

/**
 * 基于真实 MySQL 8.0 + Redis 6.2 的 Stream 微批落库、PEL 崩溃恢复、毒消息隔离与安全裁剪集成测试。
 */
public class QuotaCommitStreamIT {

    private static final String MONTH_DEC = "2026-12";
    private static final String MONTH_JAN = "2027-01";
    private static final long YUAN = QuotaAmountConverter.MICRO_CENTS_PER_YUAN;

    private static final AtomicInteger SHARD_SEQ =
            new AtomicInteger(950_000 + (int) (System.currentTimeMillis() % 40_000));

    private static QuotaJdbcTestSupport support;

    private String runId;
    private int testShard;
    private String streamKey;
    private String groupName;
    private QuotaBillingProperties properties;
    private QuotaJdbcTestSupport.MutableClock clock;
    private QuotaCommitStreamConsumer consumer;
    private QuotaStreamPelRecoveryTask pelTask;

    @BeforeClass
    public static void setUpSupport() {
        support = new QuotaJdbcTestSupport(true);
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
        testShard = SHARD_SEQ.incrementAndGet();
        streamKey = QuotaRedisKeys.commitStreamKey("{q:" + testShard + "}", false);
        groupName = "quota-it-cg-" + runId;

        properties = new QuotaBillingProperties();
        properties.getStream().setGroupName(groupName);
        properties.getStream().setBatchSize(100);
        properties.getStream().setMaxDeliveryCount(5);
        properties.getStream().setPelIdleMs(0L);
        properties.getStream().setTrimMaxLenFallback(1_000_000);
        properties.getStream().setTrimLimit(1000);

        clock = new QuotaJdbcTestSupport.MutableClock(Instant.parse("2026-12-24T06:00:00Z"), ZoneId.of("Asia/Shanghai"));
        consumer = new QuotaCommitStreamConsumer(
                support.redissonClient(),
                properties,
                support.ledgerRepo(),
                support.apikeyCostRepo(),
                support.outboxRepo(),
                support.transactionTemplate(),
                clock,
                "consumer-" + runId);
        pelTask = new QuotaStreamPelRecoveryTask(
                support.redissonClient(),
                properties,
                consumer::processEntries,
                support.reconcileDiffRepo(),
                "pel-" + runId);
    }

    @After
    public void tearDown() {
        if(support != null) {
            support.cleanupRedisByShard(testShard);
            support.cleanupMySqlByRunId(runId);
        }
    }

    @Test
    public void testNormalMicroBatchCommit_AllCommitTypes_AndOutboxAndXack() {
        RStream<String, String> stream = support.redissonClient().getStream(streamKey, StringCodec.INSTANCE);
        String childAk = "ak-c-" + runId;
        String parentAk = "ak-p-" + runId;
        String soloAk = "ak-s-" + runId;

        String r1 = "req-norm-" + runId;
        String r2 = "req-late-" + runId;
        String r3 = "req-orphan-" + runId;
        String r4 = "req-direct-" + runId;

        addCommitMessage(stream, r1, childAk, parentAk, MONTH_DEC, 2 * YUAN, YUAN, "NORMAL", "UPSTREAM_USAGE");
        addCommitMessage(stream, r2, childAk, parentAk, MONTH_DEC, 2 * YUAN, 500_000L, "LATE_COMMIT", "UPSTREAM_USAGE");
        addCommitMessage(stream, r3, childAk, parentAk, MONTH_DEC, 0L, 250_000L, "ORPHAN_COMMIT", "ESTIMATED_ON_ABORT");
        addCommitMessage(stream, r4, soloAk, "", MONTH_DEC, 0L, 300_000L, "DIRECT_NO_FREEZE", "UPSTREAM_USAGE");

        QuotaCommitBatchResult result = consumer.consumeShardOnce(testShard);
        assertEquals(4, result.getFetched());
        assertEquals(4, result.getValid());
        assertEquals(0, result.getMalformed());
        assertEquals(4, result.getInserted());
        assertEquals(0, result.getDuplicated());
        assertEquals(3, result.getUpdatedMonthRows()); // childAk, parentAk, soloAk
        assertEquals(4, result.getOutboxInserted());
        assertEquals(4, result.getAcked());

        assertEquals(ApikeyCostLedgerRepo.STATUS_NORMAL, support.ledgerRepo().findByRequestId(r1).getStatus().byteValue());
        assertEquals(ApikeyCostLedgerRepo.STATUS_LATE_COMMIT, support.ledgerRepo().findByRequestId(r2).getStatus().byteValue());
        assertEquals(ApikeyCostLedgerRepo.STATUS_ORPHAN_COMMIT, support.ledgerRepo().findByRequestId(r3).getStatus().byteValue());
        ApikeyCostLedgerDB directRow = support.ledgerRepo().findByRequestId(r4);
        assertEquals(ApikeyCostLedgerRepo.STATUS_DIRECT_NO_FREEZE, directRow.getStatus().byteValue());
        assertEquals(0, new BigDecimal("30.0000").compareTo(directRow.getActualAmount()));

        assertEquals(0, new BigDecimal("175.0000").compareTo(support.apikeyCostRepo().queryCost(childAk, MONTH_DEC)));
        assertEquals(0, new BigDecimal("175.0000").compareTo(support.apikeyCostRepo().queryCost(parentAk, MONTH_DEC)));
        assertEquals(0, new BigDecimal("30.0000").compareTo(support.apikeyCostRepo().queryCost(soloAk, MONTH_DEC)));

        assertEquals(1, support.outboxRepo().findByAggregateId(r1).size());
        assertEquals(BillingOutboxRepo.EVENT_TYPE_BILLING_SETTLED, support.outboxRepo().findByAggregateId(r1).get(0).getEventType());
        assertEquals(0L, stream.getPendingInfo(groupName).getTotal());
    }

    @Test
    public void testPoisonMessage_5FailuresQuarantinedToReconcileDiffAndAcked() {
        RStream<String, String> stream = support.redissonClient().getStream(streamKey, StringCodec.INSTANCE);
        String ak = "ak-psn-" + runId;

        // Part A：同批混入 1 条合法 + 1 条字段损坏消息，合法正常入库并 XACK，损坏消息留 PEL 第 5 次转工单
        String validReq = "req-psn-ok-" + runId;
        addCommitMessage(stream, validReq, ak, "", MONTH_DEC, YUAN, YUAN, "NORMAL", "UPSTREAM_USAGE");

        Map<String, String> badFields = new HashMap<>();
        badFields.put(QuotaCommitStreamMessage.FIELD_REQUEST_ID, "req-psn-bad-" + runId);
        badFields.put(QuotaCommitStreamMessage.FIELD_AK_CODE, ak);
        badFields.put(QuotaCommitStreamMessage.FIELD_PARENT_AK, "");
        badFields.put(QuotaCommitStreamMessage.FIELD_MONTH, MONTH_DEC);
        badFields.put(QuotaCommitStreamMessage.FIELD_FROZEN_AMT, "0");
        badFields.put(QuotaCommitStreamMessage.FIELD_ACTUAL_AMT, "not-a-number");
        badFields.put(QuotaCommitStreamMessage.FIELD_COMMIT_TYPE, "NORMAL");
        badFields.put(QuotaCommitStreamMessage.FIELD_BILLING_SOURCE, "UPSTREAM_USAGE");
        StreamMessageId badId = stream.add(StreamAddArgs.entries(badFields));

        QuotaCommitBatchResult first = consumer.consumeShardOnce(testShard);
        assertEquals(2, first.getFetched());
        assertEquals(1, first.getValid());
        assertEquals(1, first.getMalformed());
        assertEquals(1, first.getAcked());
        assertEquals(1L, stream.getPendingInfo(groupName).getTotal());

        // 已有 deliveryCount=1，接下来第 2、3、4 次仍失败不隔离，第 5 次转工单并 XACK
        for(int attempt = 2; attempt <= 4; attempt++) {
            QuotaPelRecoveryResult r = pelTask.recoverStreamOnce(streamKey, "pel-bad-" + runId, 0L, 10);
            assertEquals(1, r.getClaimed());
            assertEquals(1, r.getFailed());
            assertEquals(0, r.getPoisoned());
        }
        QuotaPelRecoveryResult fifth = pelTask.recoverStreamOnce(streamKey, "pel-bad-" + runId, 0L, 10);
        assertEquals(1, fifth.getPoisoned());
        assertEquals(0L, stream.getPendingInfo(groupName).getTotal());

        QuotaReconcileDiffDB badDiff = support.reconcileDiffRepo()
                .findByDiffKey(QuotaStreamPelRecoveryTask.buildPoisonDiffKey(streamKey, badId));
        assertNotNull(badDiff);
        assertEquals(QuotaReconcileDiffRepo.DIFF_TYPE_POISON_STREAM_MSG, badDiff.getDiffType());
        assertEquals(QuotaReconcileDiffRepo.STATUS_OPEN, badDiff.getStatus().byteValue());
        assertEquals("req-psn-bad-" + runId, badDiff.getRequestId());

        // Part B：格式合法但消费回调连续抛异常 5 次同样转工单并 XACK
        String errReq = "req-psn-err-" + runId;
        StreamMessageId errId = addCommitMessage(stream, errReq, ak, "", MONTH_DEC, YUAN, 500_000L, "NORMAL", "UPSTREAM_USAGE");
        stream.readGroup(groupName, "crashed-" + runId, StreamReadGroupArgs.neverDelivered().count(1));

        QuotaStreamPelRecoveryTask alwaysFailTask = new QuotaStreamPelRecoveryTask(
                support.redissonClient(),
                properties,
                (key, entries) -> {
                    throw new RuntimeException("simulated persistent failure");
                },
                support.reconcileDiffRepo(),
                "pel-fail-" + runId);

        for(int attempt = 2; attempt <= 4; attempt++) {
            QuotaPelRecoveryResult r = alwaysFailTask.recoverStreamOnce(streamKey, "pel-fail-" + runId, 0L, 10);
            assertEquals(1, r.getFailed());
            assertEquals(0, r.getPoisoned());
        }
        QuotaPelRecoveryResult fifthErr = alwaysFailTask.recoverStreamOnce(streamKey, "pel-fail-" + runId, 0L, 10);
        assertEquals(1, fifthErr.getPoisoned());
        assertEquals(0L, stream.getPendingInfo(groupName).getTotal());

        QuotaReconcileDiffDB errDiff = support.reconcileDiffRepo()
                .findByDiffKey(QuotaStreamPelRecoveryTask.buildPoisonDiffKey(streamKey, errId));
        assertNotNull(errDiff);
        assertEquals(errReq, errDiff.getRequestId());
        assertEquals(QuotaReconcileDiffRepo.DIFF_TYPE_POISON_STREAM_MSG, errDiff.getDiffType());
    }

    @Test
    public void testSafeXtrimMinId_NeverDeletesPendingAndTrimsAcked() {
        RStream<String, String> stream = support.redissonClient().getStream(streamKey, StringCodec.INSTANCE);
        String ak = "ak-trim-" + runId;

        addCommitMessage(stream, "req-trim-1-" + runId, ak, "", MONTH_DEC, YUAN, YUAN, "NORMAL", "UPSTREAM_USAGE");
        addCommitMessage(stream, "req-trim-2-" + runId, ak, "", MONTH_DEC, YUAN, YUAN, "NORMAL", "UPSTREAM_USAGE");
        addCommitMessage(stream, "req-trim-3-" + runId, ak, "", MONTH_DEC, YUAN, YUAN, "NORMAL", "UPSTREAM_USAGE");
        consumer.ensureGroup(stream);

        // 第 1 条正常消费并 XACK
        Map<StreamMessageId, Map<String, String>> firstBatch =
                stream.readGroup(groupName, "c-" + runId, StreamReadGroupArgs.neverDelivered().count(1));
        assertEquals(1, consumer.processEntries(streamKey, firstBatch, true).getAcked());

        // 第 2、3 条拉出但不 XACK（处于 PEL 中）
        Map<StreamMessageId, Map<String, String>> pendingBatch =
                stream.readGroup(groupName, "c-" + runId, StreamReadGroupArgs.neverDelivered().count(2));
        assertEquals(2, pendingBatch.size());
        assertEquals(2L, stream.getPendingInfo(groupName).getTotal());

        // 安全裁剪必须只删第 1 条，绝不误删 Pending 中的第 2、3 条
        long trimmedFirst = pelTask.trimStreamSafely(streamKey, true);
        assertEquals(1L, trimmedFirst);
        assertEquals(2L, stream.size());

        // 补处理并 XACK 后再次裁剪，已确认消息全部清理归零
        assertEquals(2, consumer.processEntries(streamKey, pendingBatch, true).getAcked());
        assertEquals(0L, stream.getPendingInfo(groupName).getTotal());
        long trimmedSecond = pelTask.trimStreamSafely(streamKey, true);
        assertEquals(2L, trimmedSecond);
        assertEquals(0L, stream.size());
    }

    /**
     * PEL 重放 3 次防双扣闭环验证：模拟 MySQL 已提交但 {@code XACK} 前崩溃，
     * 前 2 次接管重投仍不 {@code XACK}，第 3 次成功恢复并 {@code XACK}。
     */
    @Test
    public void testPelReplay3Times_ZeroDoubleChargeAndZeroPending() {
        RStream<String, String> stream = support.redissonClient().getStream(streamKey, StringCodec.INSTANCE);
        String childAk = "ak-rep-c-" + runId;
        String parentAk = "ak-rep-p-" + runId;
        String requestId = "req-rep-" + runId;
        long actualMicroCents = 1_230_000L; // 1.23 元 = 123.0000 分

        addCommitMessage(stream, requestId, childAk, parentAk, MONTH_DEC,
                2_000_000L, actualMicroCents, "NORMAL", "UPSTREAM_USAGE");
        consumer.ensureGroup(stream);

        // 首次拉取：MySQL 事务提交成功，但故意不执行 XACK（模拟提交后崩溃）
        Map<StreamMessageId, Map<String, String>> first = stream.readGroup(
                groupName, "crashed-" + runId, StreamReadGroupArgs.neverDelivered().count(1));
        assertEquals(1, first.size());
        QuotaCommitBatchResult initialResult = consumer.processEntries(streamKey, first, false);
        assertEquals(1, initialResult.getInserted());
        assertEquals(0, initialResult.getDuplicated());
        assertEquals(2, initialResult.getUpdatedMonthRows());
        assertEquals(1, initialResult.getOutboxInserted());
        assertEquals(0, initialResult.getAcked());
        assertEquals(1L, stream.getPendingInfo(groupName).getTotal());

        AtomicBoolean ackEnabled = new AtomicBoolean(false);
        List<QuotaCommitBatchResult> replayResults = new ArrayList<>();
        QuotaStreamPelRecoveryTask replayTask = new QuotaStreamPelRecoveryTask(
                support.redissonClient(),
                properties,
                (key, entries) -> {
                    QuotaCommitBatchResult res = consumer.processEntries(key, entries, ackEnabled.get());
                    replayResults.add(res);
                    return res;
                },
                support.reconcileDiffRepo(),
                "pel-replay-" + runId);

        // 前 2 次接管重投（deliveryCount: 1 -> 2 -> 3）：模拟仍未完成 XACK
        for(int round = 1; round <= 2; round++) {
            QuotaPelRecoveryResult res = replayTask.recoverStreamOnce(streamKey, "pel-replay-" + runId, 0L, 10);
            assertEquals(1, res.getClaimed());
            assertEquals(1, res.getFailed());
            assertEquals(0, res.getRecovered());
            assertEquals(0, res.getPoisoned());
            assertEquals(1L, stream.getPendingInfo(groupName).getTotal());
        }

        // 第 3 次接管重投（deliveryCount: 3 -> 4 < 5）：幂等跳过重复落库并成功 XACK
        ackEnabled.set(true);
        QuotaPelRecoveryResult third = replayTask.recoverStreamOnce(streamKey, "pel-replay-" + runId, 0L, 10);
        assertEquals(1, third.getClaimed());
        assertEquals(1, third.getRecovered());
        assertEquals(0, third.getFailed());
        assertEquals(0, third.getPoisoned());

        // 5 维度闭环断言：重放统计、流水条数、月汇总不双扣、Outbox 不重复、PEL 清零
        assertEquals(3, replayResults.size());
        for(int i = 0; i < 3; i++) {
            QuotaCommitBatchResult replay = replayResults.get(i);
            assertEquals(0, replay.getInserted());
            assertEquals(1, replay.getDuplicated());
            assertEquals(0, replay.getUpdatedMonthRows());
            assertEquals(0, replay.getOutboxInserted());
            assertEquals(i < 2 ? 0 : 1, replay.getAcked());
        }
        assertEquals(1L, support.ledgerRepo().countByRequestId(requestId));
        assertEquals(0, new BigDecimal("123.0000").compareTo(support.apikeyCostRepo().queryCost(childAk, MONTH_DEC)));
        assertEquals(0, new BigDecimal("123.0000").compareTo(support.apikeyCostRepo().queryCost(parentAk, MONTH_DEC)));
        assertEquals(1, support.outboxRepo().findByAggregateId(requestId).size());
        assertEquals(0L, stream.getPendingInfo(groupName).getTotal());
    }

    /**
     * 10 线程跨月（2026-12 / 2027-01）+ 交叉父子 AK 并发落库防死锁压测。
     * <p>
     * 奇偶线程刻意以正序 / 倒序构造 {@link LinkedHashMap} 批次（若无 {@code TreeMap} 全局锁序极易撞出
     * InnoDB 环路等待死锁），并为两个月份设定不同单价（1 分 vs 2 分）以严抓任何跨月混账。
     */
    @Test
    public void testConcurrent10Threads_CrossMonthAndInterleavedParentChild_ZeroDeadlock() throws Exception {
        String p1 = "ak-dl-p1-" + runId;
        String p2 = "ak-dl-p2-" + runId;
        String c1 = "ak-dl-c1-" + runId;
        String c2 = "ak-dl-c2-" + runId;
        String c3 = "ak-dl-c3-" + runId;
        String c4 = "ak-dl-c4-" + runId;

        long decMicroCents = 10_000L; // 1.0000 分
        long janMicroCents = 20_000L; // 2.0000 分

        // 8 个 (child, parent, month, actualMicroCents) 组合，涵盖 2 父 x 4 子 x 2 跨月
        String[][] specs = new String[][] {
                { c1, p1, MONTH_DEC, String.valueOf(decMicroCents) },
                { c2, p1, MONTH_JAN, String.valueOf(janMicroCents) },
                { c3, p2, MONTH_DEC, String.valueOf(decMicroCents) },
                { c4, p2, MONTH_JAN, String.valueOf(janMicroCents) },
                { c1, p1, MONTH_JAN, String.valueOf(janMicroCents) },
                { c2, p1, MONTH_DEC, String.valueOf(decMicroCents) },
                { c3, p2, MONTH_JAN, String.valueOf(janMicroCents) },
                { c4, p2, MONTH_DEC, String.valueOf(decMicroCents) }
        };

        int threads = 10;
        int roundsPerThread = 5;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch readyLatch = new CountDownLatch(threads);
        CountDownLatch startGate = new CountDownLatch(1);
        List<Future<Integer>> futures = new ArrayList<>(threads);

        try {
            for(int t = 0; t < threads; t++) {
                final int threadIdx = t;
                final boolean reverseOrder = (t % 2 == 1);
                futures.add(pool.submit(() -> {
                    readyLatch.countDown();
                    if(!startGate.await(10, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("startGate timeout");
                    }
                    int threadInserted = 0;
                    for(int round = 0; round < roundsPerThread; round++) {
                        Map<StreamMessageId, Map<String, String>> batch = new LinkedHashMap<>();
                        for(int i = 0; i < specs.length; i++) {
                            int idx = reverseOrder ? (specs.length - 1 - i) : i;
                            String[] spec = specs[idx];
                            String reqId = "req-dl-t" + threadIdx + "-r" + round + "-s" + idx + "-" + runId;
                            StreamMessageId msgId = new StreamMessageId(
                                    1_700_000_000_000L + threadIdx * 1000L + round * 100L + i, 0L);

                            Map<String, String> fields = new HashMap<>();
                            fields.put(QuotaCommitStreamMessage.FIELD_REQUEST_ID, reqId);
                            fields.put(QuotaCommitStreamMessage.FIELD_AK_CODE, spec[0]);
                            fields.put(QuotaCommitStreamMessage.FIELD_PARENT_AK, spec[1]);
                            fields.put(QuotaCommitStreamMessage.FIELD_MONTH, spec[2]);
                            fields.put(QuotaCommitStreamMessage.FIELD_FROZEN_AMT, spec[3]);
                            fields.put(QuotaCommitStreamMessage.FIELD_ACTUAL_AMT, spec[3]);
                            fields.put(QuotaCommitStreamMessage.FIELD_COMMIT_TYPE, QuotaCommitStreamMessage.COMMIT_TYPE_NORMAL);
                            fields.put(QuotaCommitStreamMessage.FIELD_BILLING_SOURCE, "UPSTREAM_USAGE");
                            batch.put(msgId, fields);
                        }

                        QuotaCommitBatchResult result = consumer.processEntries(streamKey, batch, false);
                        assertEquals(specs.length, result.getInserted());
                        assertEquals(0, result.getDuplicated());
                        assertEquals(12, result.getUpdatedMonthRows()); // 6 AK x 2 月
                        assertEquals(specs.length, result.getOutboxInserted());
                        threadInserted += result.getInserted();
                    }
                    return threadInserted;
                }));
            }

            assertTrue("workers not ready in time", readyLatch.await(10, TimeUnit.SECONDS));
            startGate.countDown();

            int totalInserted = 0;
            for(Future<Integer> future : futures) {
                totalInserted += future.get(60, TimeUnit.SECONDS);
            }
            assertEquals(threads * roundsPerThread * specs.length, totalInserted);

            // 三方核对：理论期望值 == apikey_month_cost == SUM(apikey_cost_ledger)
            BigDecimal expectedChildDec = new BigDecimal("50.0000");  // 10 * 5 * 1.0000
            BigDecimal expectedChildJan = new BigDecimal("100.0000"); // 10 * 5 * 2.0000
            BigDecimal expectedParentDec = new BigDecimal("100.0000");
            BigDecimal expectedParentJan = new BigDecimal("200.0000");

            String[] children = new String[] { c1, c2, c3, c4 };
            for(String child : children) {
                assertMonthCostAndLedger(child, MONTH_DEC, expectedChildDec);
                assertMonthCostAndLedger(child, MONTH_JAN, expectedChildJan);
            }
            assertMonthCostAndLedger(p1, MONTH_DEC, expectedParentDec);
            assertMonthCostAndLedger(p1, MONTH_JAN, expectedParentJan);
            assertMonthCostAndLedger(p2, MONTH_DEC, expectedParentDec);
            assertMonthCostAndLedger(p2, MONTH_JAN, expectedParentJan);

            // 父 AK 月汇总必须严格等于其下子 AK 月汇总之和（零跨月混账）
            assertParentEqualsChildrenSum(p1, c1, c2, MONTH_DEC);
            assertParentEqualsChildrenSum(p1, c1, c2, MONTH_JAN);
            assertParentEqualsChildrenSum(p2, c3, c4, MONTH_DEC);
            assertParentEqualsChildrenSum(p2, c3, c4, MONTH_JAN);
        } finally {
            pool.shutdownNow();
        }
    }

    private void assertMonthCostAndLedger(String akCode, String month, BigDecimal expected) {
        BigDecimal monthCost = support.apikeyCostRepo().queryCost(akCode, month);
        BigDecimal ledgerSum = support.ledgerRepo().sumActualAmountByAkAndMonth(akCode, month);
        assertNotNull("missing apikey_month_cost for " + akCode + ":" + month, monthCost);
        assertEquals("monthCost mismatch for " + akCode + ":" + month, 0, expected.compareTo(monthCost));
        assertEquals("ledgerSum mismatch for " + akCode + ":" + month, 0, expected.compareTo(ledgerSum));
    }

    private void assertParentEqualsChildrenSum(String parentAk, String child1, String child2, String month) {
        BigDecimal parentCost = support.apikeyCostRepo().queryCost(parentAk, month);
        BigDecimal sumChildren = support.apikeyCostRepo().queryCost(child1, month)
                .add(support.apikeyCostRepo().queryCost(child2, month));
        assertEquals("parent != sum(children) for " + parentAk + ":" + month, 0, sumChildren.compareTo(parentCost));
    }

    protected static StreamMessageId addCommitMessage(RStream<String, String> stream,
            String requestId,
            String akCode,
            String parentAk,
            String month,
            long frozenMicroCents,
            long actualMicroCents,
            String commitType,
            String billingSource) {
        Map<String, String> fields = new HashMap<>();
        fields.put(QuotaCommitStreamMessage.FIELD_REQUEST_ID, requestId);
        fields.put(QuotaCommitStreamMessage.FIELD_AK_CODE, akCode);
        fields.put(QuotaCommitStreamMessage.FIELD_PARENT_AK, parentAk);
        fields.put(QuotaCommitStreamMessage.FIELD_MONTH, month);
        fields.put(QuotaCommitStreamMessage.FIELD_FROZEN_AMT, String.valueOf(frozenMicroCents));
        fields.put(QuotaCommitStreamMessage.FIELD_ACTUAL_AMT, String.valueOf(actualMicroCents));
        fields.put(QuotaCommitStreamMessage.FIELD_COMMIT_TYPE, commitType);
        fields.put(QuotaCommitStreamMessage.FIELD_BILLING_SOURCE, billingSource);
        return stream.add(StreamAddArgs.entries(fields));
    }
}
