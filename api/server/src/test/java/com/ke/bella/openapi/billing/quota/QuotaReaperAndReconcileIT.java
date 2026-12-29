package com.ke.bella.openapi.billing.quota;

import static com.ke.bella.openapi.Tables.APIKEY;
import static com.ke.bella.openapi.Tables.APIKEY_COST_LEDGER;
import static com.ke.bella.openapi.Tables.APIKEY_MONTH_COST;
import static com.ke.bella.openapi.Tables.BILLING_OUTBOX_EVENT;
import static com.ke.bella.openapi.Tables.QUOTA_RECONCILE_DIFF;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.ZoneId;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.redisson.api.*;
import org.redisson.api.stream.StreamReadGroupArgs;
import org.redisson.client.codec.StringCodec;
import org.springframework.core.io.DefaultResourceLoader;

import com.ke.bella.openapi.db.repo.ApikeyCostLedgerRepo;
import com.ke.bella.openapi.db.repo.QuotaReconcileDiffRepo;
import com.ke.bella.openapi.script.LuaScriptExecutor;
import com.ke.bella.openapi.script.LuaScriptManager;
import com.ke.bella.openapi.tables.pojos.ApikeyCostLedgerDB;
import com.ke.bella.openapi.tables.pojos.QuotaReconcileDiffDB;

/**
 * 基于真实 Docker Redis 6.2 + MySQL 8.0 的 PR-5 集成测试（Reaper + 三层对账 + 幂等补账）。
 * <p>
 * 使用独立合成账期 {@code 2035-01} 与唯一 {@code runId}，避免干扰本地 {@code 2026-12} E2E 数据；
 * 同时避免超出 MySQL {@code TIMESTAMP} 上限（2038-01-19），且仅写入 {@code 01-apikey.sql} 基础列兼容 CI。
 */
public class QuotaReaperAndReconcileIT {

    private static final String TEST_MONTH = "2035-01";
    private static final long CENT = QuotaAmountConverter.MICRO_CENTS_PER_CENT;
    private static final long YUAN = QuotaAmountConverter.MICRO_CENTS_PER_YUAN;

    private static final AtomicInteger SHARD_SEQ =
            new AtomicInteger(960_000 + (int) (System.currentTimeMillis() % 30_000));

    private static QuotaJdbcTestSupport support;
    private static LuaScriptExecutor luaScriptExecutor;

    private String runId;
    private int testShard;
    private String testHashTag;
    private Set<Integer> touchedShards;
    private QuotaBillingProperties properties;
    private QuotaJdbcTestSupport.MutableClock clock;
    private RedisQuotaLedgerService ledgerService;
    private QuotaCommitStreamConsumer streamConsumer;
    private QuotaZombieReaperTask reaperTask;
    private QuotaReconcileService reconcileService;

    @BeforeClass
    public static void setUpSupport() {
        support = new QuotaJdbcTestSupport(true);
        LuaScriptManager scriptManager = new LuaScriptManager(
                support.redissonClient(), new DefaultResourceLoader(), null);
        luaScriptExecutor = new LuaScriptExecutor(support.redissonClient(), scriptManager);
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
        testHashTag = "{q:" + testShard + "}";
        touchedShards = new HashSet<>();
        touchedShards.add(testShard);

        properties = new QuotaBillingProperties();
        properties.setShardCount(64);
        properties.getStream().setGroupName("quota-pr5-it-cg-" + runId);
        properties.getStream().setBatchSize(100);
        properties.getReaper().setBatchSize(200);
        properties.getReaper().setLockLeaseSeconds(30);
        properties.getReconcile().setMaxAutoFixCents(new BigDecimal("1000.0000"));
        properties.getReconcile().setMaxAutoFixRatio(new BigDecimal("0.01"));

        clock = new QuotaJdbcTestSupport.MutableClock(
                Instant.parse("2035-01-15T06:00:00Z"), ZoneId.of("Asia/Shanghai"));

        QuotaDbCostLoader dbCostLoader = (akCode, month) -> {
            BigDecimal cost = support.apikeyCostRepo().queryCost(akCode, month);
            return cost == null ? BigDecimal.ZERO : cost;
        };
        ledgerService = new RedisQuotaLedgerService(support.redissonClient(), luaScriptExecutor, dbCostLoader);
        streamConsumer = new QuotaCommitStreamConsumer(
                support.redissonClient(),
                properties,
                support.ledgerRepo(),
                support.apikeyCostRepo(),
                support.outboxRepo(),
                support.transactionTemplate(),
                clock,
                "pr5-consumer-" + runId);
        reaperTask = new QuotaZombieReaperTask(
                support.redissonClient(),
                ledgerService,
                support.reconcileDiffRepo(),
                properties,
                clock);
        reconcileService = new QuotaReconcileService(
                support.redissonClient(),
                ledgerService,
                support.ledgerRepo(),
                support.apikeyCostRepo(),
                support.outboxRepo(),
                support.reconcileDiffRepo(),
                new ApikeyQuotaParentResolver(support.dsl()),
                properties,
                support.transactionTemplate(),
                clock);

        cleanupTestData();
    }

    @After
    public void tearDown() {
        cleanupTestData();
    }

    @Test
    public void testAdjustUsedLua_MissingKeyNoDirtyCreation_AndNegativeFloorClamp() {
        String akCode = "ak-adj-" + runId;
        String balKey = QuotaRedisKeys.balanceKey(testHashTag, TEST_MONTH, akCode, false);
        RedissonClient redis = support.redissonClient();

        // 1. Key 不存在时返回 MISSING，且绝不隐式创建脏 Key
        QuotaAdjustResult missing = ledgerService.adjustUsedIfPresent(testHashTag, TEST_MONTH, akCode, false, 30_000L);
        assertEquals(QuotaAdjustResult.Status.MISSING, missing.getStatus());
        assertNull(ledgerService.readBalanceIfPresent(testHashTag, TEST_MONTH, akCode, false));
        assertEquals(0L, redis.getKeys().countExists(balKey));

        // 2. 初始化账本 Hash（used=50000, frozen=20000），验证正向增量、负向增量及下限钳位到 0 不破坏 frozen
        RMap<String, String> map = redis.getMap(balKey, StringCodec.INSTANCE);
        map.put("used", "50000");
        map.put("frozen", "20000");

        QuotaAdjustResult noop = ledgerService.adjustUsedIfPresent(testHashTag, TEST_MONTH, akCode, false, 0L);
        assertEquals(QuotaAdjustResult.Status.NOOP, noop.getStatus());
        assertEquals(50_000L, noop.getNewUsedMicroCents());

        QuotaAdjustResult plus = ledgerService.adjustUsedIfPresent(testHashTag, TEST_MONTH, akCode, false, 30_000L);
        assertEquals(QuotaAdjustResult.Status.ADJUSTED, plus.getStatus());
        assertEquals(30_000L, plus.getAppliedDeltaMicroCents());
        assertEquals(80_000L, plus.getNewUsedMicroCents());

        QuotaAdjustResult minus = ledgerService.adjustUsedIfPresent(testHashTag, TEST_MONTH, akCode, false, -20_000L);
        assertEquals(QuotaAdjustResult.Status.ADJUSTED, minus.getStatus());
        assertEquals(-20_000L, minus.getAppliedDeltaMicroCents());
        assertEquals(60_000L, minus.getNewUsedMicroCents());

        QuotaAdjustResult clamped = ledgerService.adjustUsedIfPresent(testHashTag, TEST_MONTH, akCode, false, -200_000L);
        assertEquals(QuotaAdjustResult.Status.ADJUSTED, clamped.getStatus());
        assertEquals(-60_000L, clamped.getAppliedDeltaMicroCents());
        assertEquals(0L, clamped.getNewUsedMicroCents());

        QuotaBalanceSnapshot snap = ledgerService.readBalanceIfPresent(testHashTag, TEST_MONTH, akCode, false);
        assertNotNull(snap);
        assertEquals(0L, snap.getUsedMicroCents());
        assertEquals(20_000L, snap.getFrozenMicroCents());
    }

    @Test
    public void testReaper_NormalReclaim_NotExpired_StaleAndMalformedIsolation() {
        long nowMs = clock.millis();
        String childAk = "ak-rp-c-" + runId;
        String parentAk = "ak-rp-p-" + runId;
        QuotaRouteDecision normalRoute = buildRoute(childAk, parentAk, testShard, false);
        QuotaRouteDecision shadowRoute = buildRoute(childAk, parentAk, testShard, true);

        // 1. 正常分片冻结 3 笔：过期僵尸 + 未过期活跃 + 已 COMMIT 后手工塞回的过期残留索引
        String expiredReq = "req-exp-" + runId;
        String activeReq = "req-act-" + runId;
        String staleReq = "req-stale-" + runId;
        ledgerService.freeze(freezeReq(normalRoute, expiredReq, 2 * YUAN, nowMs - 5_000L));
        ledgerService.freeze(freezeReq(normalRoute, activeReq, YUAN, nowMs + 60_000L));
        ledgerService.freeze(freezeReq(normalRoute, staleReq, 500_000L, nowMs - 3_000L));
        ledgerService.commit(commitReq(normalRoute, staleReq, 300_000L));

        // 人为往 ZSet 注入已 COMMIT 的过期残留 member + score 最小的损坏脏 member
        RScoredSortedSet<String> normalZSet = support.redissonClient().getScoredSortedSet(
                QuotaRedisKeys.freezeZSetKey(normalRoute), StringCodec.INSTANCE);
        normalZSet.add(nowMs - 10_000L, "corrupt|member");
        normalZSet.add(nowMs - 2_000L, QuotaRedisKeys.zsetMember(staleReq, childAk, parentAk, TEST_MONTH));
        // 把未过期请求 score 改到过去，验证 cancel.lua 仍靠 reqKey.expireAt 二次把关返回 NOT_EXPIRED 不误杀
        normalZSet.add(nowMs - 1_000L, QuotaRedisKeys.zsetMember(activeReq, childAk, parentAk, TEST_MONTH));

        // 2. Shadow 分片冻结 1 笔已过期影子请求
        String shadowExpReq = "req-shd-exp-" + runId;
        ledgerService.freeze(freezeReq(shadowRoute, shadowExpReq, YUAN, nowMs - 5_000L));

        QuotaReaperResult normalRes = reaperTask.reapShardOnce(testShard, false);
        assertEquals(1, normalRes.getShardsScanned());
        assertEquals(1, normalRes.getReclaimed());
        assertEquals(1, normalRes.getDiffsRecorded());
        assertEquals(1, normalRes.getNotExpired());
        assertEquals(1, normalRes.getCleanedStale());
        assertEquals(1, normalRes.getMalformedRemoved());
        assertEquals(0, normalRes.getFailed());
        assertEquals(2 * YUAN, normalRes.getTotalReleasedMicroCents());

        // 父子仅剩未过期 activeReq 的 1 元冻结，ZSet 仅剩 activeReq 1 条
        assertEquals(YUAN, ledgerService.readBalanceIfPresent(testHashTag, TEST_MONTH, childAk, false).getFrozenMicroCents());
        assertEquals(YUAN, ledgerService.readBalanceIfPresent(testHashTag, TEST_MONTH, parentAk, false).getFrozenMicroCents());
        assertEquals(1, normalZSet.size());
        assertTrue(normalZSet.contains(QuotaRedisKeys.zsetMember(activeReq, childAk, parentAk, TEST_MONTH)));

        QuotaReconcileDiffDB zombieDiff = support.reconcileDiffRepo().findByDiffKey("ZOMBIE:" + expiredReq);
        assertNotNull(zombieDiff);
        assertEquals(QuotaReconcileDiffRepo.DIFF_TYPE_ZOMBIE_TIMEOUT, zombieDiff.getDiffType());
        assertEquals(QuotaReconcileDiffRepo.STATUS_OPEN, zombieDiff.getStatus().byteValue());
        assertEquals(0, new BigDecimal("200.0000").compareTo(zombieDiff.getActualAmount()));
        assertEquals(0, new BigDecimal("-200.0000").compareTo(zombieDiff.getDiffAmount()));

        // 3. Shadow 分片回收后绝不污染正式 quota_reconcile_diff 表
        QuotaReaperResult shadowRes = reaperTask.reapShardOnce(testShard, true);
        assertEquals(1, shadowRes.getReclaimed());
        assertEquals(0, shadowRes.getDiffsRecorded());
        assertNull(support.reconcileDiffRepo().findByDiffKey("ZOMBIE:" + shadowExpReq));
        assertEquals(0L, ledgerService.readBalanceIfPresent(testHashTag, TEST_MONTH, childAk, true).getFrozenMicroCents());
    }

    @Test
    public void testLayer1_InternalLedgerVsSummary_DetectsTamperedSummaryWithoutOverwriting() {
        long nowMs = clock.millis();
        String childAk = "ak-l1-c-" + runId;
        String parentAk = "ak-l1-p-" + runId;
        QuotaRouteDecision route = buildRoute(childAk, parentAk, testShard, false);

        String req1 = "req-l1-1-" + runId;
        String req2 = "req-l1-2-" + runId;
        ledgerService.freeze(freezeReq(route, req1, YUAN, nowMs + 60_000L));
        ledgerService.commit(commitReq(route, req1, 40 * CENT));
        ledgerService.freeze(freezeReq(route, req2, YUAN, nowMs + 60_000L));
        ledgerService.commit(commitReq(route, req2, 60 * CENT));

        streamConsumer.consumeShardOnce(testShard);

        // 1. 初始完全自洽
        InternalReconcileResult clean = reconcileService.reconcileInternalLedgerVsSummary(TEST_MONTH);
        assertEquals(2, clean.getCheckedAks());
        assertEquals(2, clean.getMatchedAks());
        assertEquals(0, clean.getDiffAks());

        // 2. 人为篡改子 AK 月汇总 +10.0000 分，验证检出 LEDGER_SUMMARY_DIFF(OPEN) 且绝不覆写 DB
        support.dsl().update(APIKEY_MONTH_COST)
                .set(APIKEY_MONTH_COST.AMOUNT, APIKEY_MONTH_COST.AMOUNT.add(new BigDecimal("10.0000")))
                .where(APIKEY_MONTH_COST.AK_CODE.eq(childAk))
                .and(APIKEY_MONTH_COST.MONTH.eq(TEST_MONTH))
                .execute();

        InternalReconcileResult tampered = reconcileService.reconcileInternalLedgerVsSummary(TEST_MONTH);
        assertEquals(2, tampered.getCheckedAks());
        assertEquals(1, tampered.getMatchedAks());
        assertEquals(1, tampered.getDiffAks());
        assertEquals(1, tampered.getDiffsRecorded());
        assertEquals(0, new BigDecimal("-10.0000").compareTo(tampered.getDiffs().get(0).getDiffCents()));

        List<QuotaReconcileDiffDB> diffs = support.reconcileDiffRepo()
                .listByMonthAndType(TEST_MONTH, QuotaReconcileDiffRepo.DIFF_TYPE_LEDGER_SUMMARY_DIFF);
        assertEquals(1, diffs.size());
        assertEquals(QuotaReconcileDiffRepo.STATUS_OPEN, diffs.get(0).getStatus().byteValue());
        assertEquals(childAk, diffs.get(0).getAkCode());
        // 汇总表原值 110.0000 绝未被静默覆盖
        assertEquals(0, new BigDecimal("110.0000").compareTo(support.apikeyCostRepo().queryCost(childAk, TEST_MONTH)));
    }

    @Test
    public void testLayer2_FuseTripped_OverCentsOverRatioAndZeroMysql_RedisUntouched() {
        String parentAk = "ak-f-p-" + runId;
        String inactiveChildAk = "ak-f-ic-" + runId;
        String ratioAk = "ak-f-ratio-" + runId;
        String zeroAk = "ak-f-zero-" + runId;

        insertApikey(parentAk, "", "active");
        insertApikey(inactiveChildAk, parentAk, "inactive");
        insertApikey(ratioAk, "", "active");
        insertApikey(zeroAk, "", "active");

        int childShard = trackShard(parentAk);
        int ratioShard = trackShard(ratioAk);
        int zeroShard = trackShard(zeroAk);

        // 1. inactive 子 AK：mysql=500000.0000 vs redis=498500.0000（差额 +1500 分 > 1000 分上限）
        support.apikeyCostRepo().upsertIncrement(inactiveChildAk, TEST_MONTH, new BigDecimal("500000.0000"));
        seedRedisBalance(childShard, inactiveChildAk, 498_500L * CENT, 0L);

        // 2. 比例超限 AK：mysql=5000.0000 vs redis=4900.0000（差额 +100 分 <= 1000 分，但占比 2% > 1%）
        support.apikeyCostRepo().upsertIncrement(ratioAk, TEST_MONTH, new BigDecimal("5000.0000"));
        seedRedisBalance(ratioShard, ratioAk, 4_900L * CENT, 0L);

        // 3. 零基准 AK：mysql=0.0000 vs redis=5.0000（50,000 微厘）
        support.dsl().insertInto(APIKEY_MONTH_COST,
                        APIKEY_MONTH_COST.AK_CODE, APIKEY_MONTH_COST.MONTH, APIKEY_MONTH_COST.AMOUNT)
                .values(zeroAk, TEST_MONTH, BigDecimal.ZERO)
                .execute();
        seedRedisBalance(zeroShard, zeroAk, 5L * CENT, 0L);

        CacheReconcileResult result = reconcileService.reconcileRedisVsMysql(TEST_MONTH);
        assertEquals(3, result.getAksChecked());
        assertEquals(0, result.getAksAutoFixed());
        assertEquals(3, result.getAksFuseTripped());
        assertEquals(3, result.getDiffsRecorded());
        assertEquals(0, result.getFailed());

        // 确认 3 个 AK 的 Redis used 均原样未动
        assertEquals(498_500L * CENT, readRedisUsed(childShard, inactiveChildAk));
        assertEquals(4_900L * CENT, readRedisUsed(ratioShard, ratioAk));
        assertEquals(5L * CENT, readRedisUsed(zeroShard, zeroAk));

        List<QuotaReconcileDiffDB> diffs = support.reconcileDiffRepo()
                .listByMonthAndType(TEST_MONTH, QuotaReconcileDiffRepo.DIFF_TYPE_REDIS_MYSQL_DIFF);
        assertEquals(3, diffs.size());
        for(QuotaReconcileDiffDB diff : diffs) {
            assertEquals(QuotaReconcileDiffRepo.STATUS_OPEN, diff.getStatus().byteValue());
        }
    }

    @Test
    public void testReaper_ConcurrentLateCommitCollision_ZeroNegativeFrozenAndAccurateLedger() throws Exception {
        // 1. 在 testShard 真实 FREEZE 1 笔已过期父子请求
        long nowMs = clock.millis();
        String childAk = "ak-coll-c-" + runId;
        String parentAk = "ak-coll-p-" + runId;
        QuotaRouteDecision route = buildRoute(childAk, parentAk, testShard, false);
        String reqId = "req-coll-" + runId;
        long actualMicroCents = 150 * CENT;
        BigDecimal expectedCents = new BigDecimal("150.0000");
        ledgerService.freeze(freezeReq(route, reqId, 2 * YUAN, nowMs - 1000L));

        // 2. 双线程并发撞车：Reaper 回收 vs 迟到 COMMIT
        ExecutorService pool = Executors.newFixedThreadPool(2);
        CountDownLatch startGate = new CountDownLatch(2);
        QuotaReaperResult reaperRes;
        QuotaCommitResult commitRes;
        try {
            Future<QuotaReaperResult> reaperFuture = pool.submit(() -> {
                startGate.countDown();
                startGate.await();
                return reaperTask.reapShardOnce(testShard, false);
            });
            Future<QuotaCommitResult> commitFuture = pool.submit(() -> {
                startGate.countDown();
                startGate.await();
                return ledgerService.commit(commitReq(route, reqId, actualMicroCents));
            });

            reaperRes = reaperFuture.get(10, TimeUnit.SECONDS);
            commitRes = commitFuture.get(10, TimeUnit.SECONDS);
        } finally {
            pool.shutdownNow();
        }

        // 无论谁先赢，commit 必为 OK（commit 赢）或 LATE_COMMITTED（reaper 赢）
        assertEquals(1, reaperRes.getShardsScanned());
        assertTrue(commitRes.getStatus() == QuotaCommitResult.Status.OK
                || commitRes.getStatus() == QuotaCommitResult.Status.LATE_COMMITTED);

        // 3. 消费 Redis Stream 落库到 MySQL
        QuotaCommitBatchResult batchRes = streamConsumer.consumeShardOnce(testShard);
        assertEquals(1, batchRes.getInserted());
        assertEquals(1, batchRes.getAcked());

        // 4.1 父/子 Redis 终态：frozen 归零、used 精确等于 150.0000 分
        assertEquals(0L, ledgerService.readBalanceIfPresent(testHashTag, TEST_MONTH, childAk, false).getFrozenMicroCents());
        assertEquals(actualMicroCents, ledgerService.readBalanceIfPresent(testHashTag, TEST_MONTH, childAk, false).getUsedMicroCents());
        assertEquals(0L, ledgerService.readBalanceIfPresent(testHashTag, TEST_MONTH, parentAk, false).getFrozenMicroCents());
        assertEquals(actualMicroCents, ledgerService.readBalanceIfPresent(testHashTag, TEST_MONTH, parentAk, false).getUsedMicroCents());

        // 4.2 MySQL 流水表：严格 1 行且实扣金额 == 150.0000 分
        assertEquals(1L, support.ledgerRepo().countByRequestId(reqId));
        ApikeyCostLedgerDB ledgerRow = support.ledgerRepo().findByRequestId(reqId);
        assertNotNull(ledgerRow);
        assertEquals(0, expectedCents.compareTo(ledgerRow.getActualAmount()));

        // 4.3 MySQL 月汇总表：子/父 AK 均 == 150.0000 分
        assertEquals(0, expectedCents.compareTo(support.apikeyCostRepo().queryCost(childAk, TEST_MONTH)));
        assertEquals(0, expectedCents.compareTo(support.apikeyCostRepo().queryCost(parentAk, TEST_MONTH)));

        // 4.4 两种胜负分支精确不变量校验
        if(commitRes.getStatus() == QuotaCommitResult.Status.LATE_COMMITTED) {
            assertEquals(1, reaperRes.getReclaimed());
            assertEquals(ApikeyCostLedgerRepo.STATUS_LATE_COMMIT, ledgerRow.getStatus().byteValue());
            assertNotNull(support.reconcileDiffRepo().findByDiffKey("ZOMBIE:" + reqId));
        } else {
            assertEquals(0, reaperRes.getReclaimed());
            assertEquals(ApikeyCostLedgerRepo.STATUS_NORMAL, ledgerRow.getStatus().byteValue());
        }
    }

    @Test
    public void testReaper_MultiThreadRLockMutualExclusion_SingleScannerWins() throws Exception {
        // 1. 在 testShard 冻结 15 笔已过期的父子请求
        long nowMs = clock.millis();
        String childAk = "ak-lock-c-" + runId;
        String parentAk = "ak-lock-p-" + runId;
        QuotaRouteDecision route = buildRoute(childAk, parentAk, testShard, false);

        int zombieCount = 15;
        for(int i = 0; i < zombieCount; i++) {
            String reqId = "req-lock-" + i + "-" + runId;
            ledgerService.freeze(freezeReq(route, reqId, YUAN, nowMs - 5_000L));
        }

        // 2. 启动 5 个线程同时抢锁扫描同一分片
        int threadCount = 5;
        ExecutorService pool = Executors.newFixedThreadPool(threadCount);
        CountDownLatch startGate = new CountDownLatch(threadCount);
        QuotaReaperResult total = QuotaReaperResult.empty();
        try {
            List<Future<QuotaReaperResult>> futures = new ArrayList<>(threadCount);
            for(int i = 0; i < threadCount; i++) {
                futures.add(pool.submit(() -> {
                    startGate.countDown();
                    startGate.await();
                    return reaperTask.reapShardOnce(testShard, false);
                }));
            }
            for(Future<QuotaReaperResult> future : futures) {
                total = total.plus(future.get(10, TimeUnit.SECONDS));
            }
        } finally {
            pool.shutdownNow();
        }

        // 3.1 汇总结果不变量（互斥跳过 + 严格只回收 15 笔）
        assertEquals(threadCount, total.getShardsScanned() + total.getShardsSkippedLocked());
        assertTrue(total.getShardsScanned() >= 1);
        assertTrue(total.getShardsSkippedLocked() >= 1);
        assertEquals(zombieCount, total.getReclaimed());
        assertEquals(zombieCount, total.getDiffsRecorded());
        assertEquals(0, total.getFailed());

        // 3.2 Redis 终态：父/子 frozen 全部归零，ZSet 已清空
        assertEquals(0L, ledgerService.readBalanceIfPresent(testHashTag, TEST_MONTH, childAk, false).getFrozenMicroCents());
        assertEquals(0L, ledgerService.readBalanceIfPresent(testHashTag, TEST_MONTH, parentAk, false).getFrozenMicroCents());
        assertEquals(0, support.redissonClient()
                .getScoredSortedSet(QuotaRedisKeys.freezeZSetKey(route), StringCodec.INSTANCE)
                .size());

        // 3.3 MySQL 终态：ZOMBIE_TIMEOUT 工单严格 15 条，零重复
        List<QuotaReconcileDiffDB> diffs = support.reconcileDiffRepo()
                .listByMonthAndType(TEST_MONTH, QuotaReconcileDiffRepo.DIFF_TYPE_ZOMBIE_TIMEOUT);
        assertEquals(zombieCount, diffs.size());
    }

    @Test
    public void testLayer2_InFlightPendingAndLagSkipped_ThenAutoFixedViaHincrbyAfterDrain() {
        // 1.1 写入 apikey 父子关系（Layer 2 靠 ApikeyQuotaParentResolver 定位子 AK 所属分片）
        String parentAk = "ak-l2-p-" + runId;
        String childAk = "ak-l2-c-" + runId;
        insertApikey(parentAk, "", "active");
        insertApikey(childAk, parentAk, "active");
        int shard = trackShard(parentAk);

        // 1.2 预置 100000 分（1000 元）对齐基线，保证后面 50 分漂移满足 <= 10 元 且 <= 1%
        BigDecimal baseCents = new BigDecimal("100000.0000");
        support.apikeyCostRepo().upsertIncrement(parentAk, TEST_MONTH, baseCents);
        support.apikeyCostRepo().upsertIncrement(childAk, TEST_MONTH, baseCents);
        seedRedisBalance(shard, parentAk, 100_000L * CENT, 0L);
        seedRedisBalance(shard, childAk, 100_000L * CENT, 0L);

        // 1.3 真实 FREEZE -> COMMIT(100 分)，此时 Redis=100100 分、MySQL=100000 分，Stream 有 1 条未消费消息（Lag > 0）
        QuotaRouteDecision route = buildRoute(childAk, parentAk, shard, false);
        String reqId = "req-l2-inflight-" + runId;
        ledgerService.freeze(freezeReq(route, reqId, 200 * CENT, clock.millis() + 60_000L));
        ledgerService.commit(commitReq(route, reqId, 100 * CENT));

        // 1.4 阶段 ①：Lag > 0 时调用 Layer 2，必须整片跳过，绝不能误把 Redis 减回 100000
        CacheReconcileResult lagRes = reconcileService.reconcileRedisVsMysql(TEST_MONTH);
        assertEquals(1, lagRes.getShardsSkippedInFlight());
        assertEquals(0, lagRes.getAksAutoFixed());
        assertEquals(100_100L * CENT, readRedisUsed(shard, childAk));

        // 2. 阶段 ②：建组并 readGroup 拉出消息但不 XACK，制造 Pending == 1（Lag == 0）
        String hashTag = "{q:" + shard + "}";
        String streamKey = QuotaRedisKeys.commitStreamKey(hashTag, false);
        RStream<String, String> stream = support.redissonClient().getStream(streamKey, StringCodec.INSTANCE);
        streamConsumer.ensureGroup(stream);
        Map<StreamMessageId, Map<String, String>> rawEntries = stream.readGroup(
                properties.getStream().getGroupName(),
                "it-pending-consumer",
                StreamReadGroupArgs.neverDelivered().count(10));
        assertEquals(1, rawEntries.size());

        // Pending > 0 时调用 Layer 2，必须继续整片跳过
        CacheReconcileResult pendingRes = reconcileService.reconcileRedisVsMysql(TEST_MONTH);
        assertEquals(1, pendingRes.getShardsSkippedInFlight());
        assertEquals(0, pendingRes.getAksAutoFixed());
        assertEquals(100_100L * CENT, readRedisUsed(shard, childAk));

        // 3.1 真正落库并 XACK 排空 Stream（true = 事务提交后自动 XACK）
        //     排空后：MySQL 与 Redis 的父/子均对齐为 100100 分，Pending == 0 && Lag == 0
        QuotaCommitBatchResult batch = streamConsumer.processEntries(streamKey, rawEntries, true);
        assertEquals(1, batch.getInserted());
        assertEquals(1, batch.getAcked());

        // 3.2 人为把子 AK 的 Redis used 扣少 50 分，制造安全阈值内的小漂移（50 分 <= 1000 分 且 <= 100100 * 1%）
        ledgerService.adjustUsedIfPresent(hashTag, TEST_MONTH, childAk, false, -50L * CENT);
        assertEquals(100_050L * CENT, readRedisUsed(shard, childAk));

        // 3.3 阶段 ③：Stream 已排空，调用 Layer 2 应自动 HINCRBY +50 分拉齐，并落 AUTO_FIXED 工单
        CacheReconcileResult fixedRes = reconcileService.reconcileRedisVsMysql(TEST_MONTH);
        assertEquals(1, fixedRes.getShardsChecked());
        assertEquals(0, fixedRes.getShardsSkippedInFlight());
        assertEquals(2, fixedRes.getAksChecked());
        assertEquals(1, fixedRes.getAksMatched());   // parentAk 账实一致
        assertEquals(1, fixedRes.getAksAutoFixed()); // childAk 自动纠偏 +50 分
        assertEquals(0, fixedRes.getAksFuseTripped());
        assertEquals(1, fixedRes.getDiffsRecorded());

        // 3.4 核验终态：子 AK Redis used 精确拉回 100100 分，MySQL 落 1 条 AUTO_FIXED 工单
        assertEquals(100_100L * CENT, readRedisUsed(shard, childAk));
        List<QuotaReconcileDiffDB> diffs = support.reconcileDiffRepo()
                .listByMonthAndType(TEST_MONTH, QuotaReconcileDiffRepo.DIFF_TYPE_REDIS_MYSQL_DIFF);
        assertEquals(1, diffs.size());
        assertEquals(QuotaReconcileDiffRepo.STATUS_AUTO_FIXED, diffs.get(0).getStatus().byteValue());
        assertEquals(childAk, diffs.get(0).getAkCode());
        assertEquals(0, new BigDecimal("50.0000").compareTo(diffs.get(0).getDiffAmount()));
    }

    @Test
    public void testLayer3_IdempotentBackfill_ThreeCallsZeroDoubleBilling_AndMissingRedisKeySafe() {
        // 1. 准备父子 AK：只在 Redis 初始化子 AK（used = 1 分），父 AK 刻意不建 Key
        String parentAk = "ak-l3-p-" + runId;
        String childAk = "ak-l3-c-" + runId;
        int shard = trackShard(parentAk);
        String hashTag = "{q:" + shard + "}";
        seedRedisBalance(shard, childAk, 1L * CENT, 0L);

        String reqId = "req-bf-it-" + runId;
        BigDecimal amountCents = new BigDecimal("25.5000");
        long amountMicroCents = QuotaAmountConverter.centsToMicroCentsForSettlement(amountCents);
        QuotaBackfillRequest req = QuotaBackfillRequest.builder()
                .requestId(reqId)
                .akCode(childAk)
                .parentAkCode(parentAk)
                .month(TEST_MONTH)
                .actualAmountCents(amountCents)
                .endpoint("/v1/chat/completions")
                .model("mock-gpt-4o")
                .channelCode("ch-backfill")
                .reason("redis_aof_1s_window_backfill")
                .build();

        // 2. 用同一个 requestId 连续补账 3 次：仅第 1 次入账，第 2/3 次幂等拦下
        QuotaBackfillResult r1 = reconcileService.compensateMissingBilling(req);
        QuotaBackfillResult r2 = reconcileService.compensateMissingBilling(req);
        QuotaBackfillResult r3 = reconcileService.compensateMissingBilling(req);

        assertEquals(QuotaBackfillResult.Status.COMPENSATED, r1.getStatus());
        assertTrue(r1.isLedgerInserted());
        assertEquals(2, r1.getUpdatedMonthRows());
        assertTrue(r1.isOutboxInserted());
        assertTrue(r1.isChildRedisAdjusted());
        assertFalse(r1.isParentRedisAdjusted());

        for(QuotaBackfillResult dup : new QuotaBackfillResult[] { r2, r3 }) {
            assertEquals(QuotaBackfillResult.Status.ALREADY_EXISTS, dup.getStatus());
            assertFalse(dup.isLedgerInserted());
            assertEquals(0, dup.getUpdatedMonthRows());
            assertFalse(dup.isOutboxInserted());
            assertFalse(dup.isChildRedisAdjusted());
            assertFalse(dup.isParentRedisAdjusted());
        }

        // 3. 核验 MySQL + Redis 终态：严格 0 双扣，父 AK 绝不隐式建脏 Key
        assertEquals(1L, support.ledgerRepo().countByRequestId(reqId));
        ApikeyCostLedgerDB ledgerRow = support.ledgerRepo().findByRequestId(reqId);
        assertNotNull(ledgerRow);
        assertEquals(ApikeyCostLedgerRepo.STATUS_RECONCILE_COMPENSATED, ledgerRow.getStatus().byteValue());
        assertEquals(QuotaReconcileService.BILLING_SOURCE_RECONCILE_BACKFILL, ledgerRow.getBillingSource());
        assertEquals(0, amountCents.compareTo(ledgerRow.getActualAmount()));

        assertEquals(0, amountCents.compareTo(support.apikeyCostRepo().queryCost(childAk, TEST_MONTH)));
        assertEquals(0, amountCents.compareTo(support.apikeyCostRepo().queryCost(parentAk, TEST_MONTH)));
        assertEquals(1, support.outboxRepo().findByAggregateId(reqId).size());

        assertEquals(1L * CENT + amountMicroCents, readRedisUsed(shard, childAk));
        assertNull(ledgerService.readBalanceIfPresent(hashTag, TEST_MONTH, parentAk, false));
    }

    protected int trackShard(String rootAkCode) {
        int shard = QuotaRouteResolver.computeShard(rootAkCode, properties.getEffectiveShardCount());
        touchedShards.add(shard);
        return shard;
    }

    protected void insertApikey(String code, String parentCode, String status) {
        support.dsl().insertInto(APIKEY,
                        APIKEY.CODE, APIKEY.AK_SHA, APIKEY.AK_DISPLAY, APIKEY.NAME, APIKEY.PARENT_CODE, APIKEY.STATUS)
                .values(code, "sha-" + code, "sk****" + runId, code, parentCode, status)
                .execute();
    }

    protected void seedRedisBalance(int shard, String akCode, long usedMicroCents, long frozenMicroCents) {
        String balKey = QuotaRedisKeys.balanceKey("{q:" + shard + "}", TEST_MONTH, akCode, false);
        RMap<String, String> map = support.redissonClient().getMap(balKey, StringCodec.INSTANCE);
        map.put("used", String.valueOf(usedMicroCents));
        map.put("frozen", String.valueOf(frozenMicroCents));
    }

    protected long readRedisUsed(int shard, String akCode) {
        QuotaBalanceSnapshot snap = ledgerService.readBalanceIfPresent("{q:" + shard + "}", TEST_MONTH, akCode, false);
        assertNotNull(snap);
        return snap.getUsedMicroCents();
    }

    protected QuotaRouteDecision buildRoute(String akCode, String parentAkCode, int shard, boolean shadow) {
        String rootAkCode = (parentAkCode == null || parentAkCode.isEmpty()) ? akCode : parentAkCode;
        return QuotaRouteDecision.builder()
                .akCode(akCode)
                .parentAkCode(parentAkCode == null ? "" : parentAkCode)
                .rootAkCode(rootAkCode)
                .shard(shard)
                .hashTag("{q:" + shard + "}")
                .mode(shadow ? QuotaMode.SHADOW : QuotaMode.ENFORCE)
                .build();
    }

    protected QuotaFreezeRequest freezeReq(QuotaRouteDecision route, String requestId, long frozenMicroCents, long expireAtMs) {
        return QuotaFreezeRequest.builder()
                .route(route)
                .requestId(requestId)
                .month(TEST_MONTH)
                .frozenMicroCents(frozenMicroCents)
                .childQuotaMicroCents(1_000_000L * YUAN)
                .parentQuotaMicroCents(1_000_000L * YUAN)
                .expireAtMs(expireAtMs)
                .build();
    }

    protected QuotaCommitRequest commitReq(QuotaRouteDecision route, String requestId, long actualMicroCents) {
        return QuotaCommitRequest.builder()
                .route(route)
                .requestId(requestId)
                .month(TEST_MONTH)
                .actualMicroCents(actualMicroCents)
                .billingSource(QuotaSettlementService.BILLING_SOURCE_UPSTREAM_USAGE)
                .endpoint("/v1/chat/completions")
                .model("mock-gpt-4o")
                .channelCode("ch-it")
                .build();
    }

    private void cleanupTestData() {
        if(support == null) {
            return;
        }
        String runPattern = "%" + runId + "%";
        support.dsl().deleteFrom(APIKEY_COST_LEDGER)
                .where(APIKEY_COST_LEDGER.MONTH.eq(TEST_MONTH)
                        .or(APIKEY_COST_LEDGER.REQUEST_ID.like(runPattern)))
                .execute();
        support.dsl().deleteFrom(APIKEY_MONTH_COST)
                .where(APIKEY_MONTH_COST.MONTH.eq(TEST_MONTH)
                        .or(APIKEY_MONTH_COST.AK_CODE.like(runPattern)))
                .execute();
        support.dsl().deleteFrom(BILLING_OUTBOX_EVENT)
                .where(BILLING_OUTBOX_EVENT.EVENT_ID.like(runPattern)
                        .or(BILLING_OUTBOX_EVENT.AGGREGATE_ID.like(runPattern)))
                .execute();
        support.dsl().deleteFrom(QUOTA_RECONCILE_DIFF)
                .where(QUOTA_RECONCILE_DIFF.MONTH.eq(TEST_MONTH)
                        .or(QUOTA_RECONCILE_DIFF.DIFF_KEY.like(runPattern)))
                .execute();
        support.dsl().deleteFrom(APIKEY)
                .where(APIKEY.CODE.like(runPattern))
                .execute();

        if(touchedShards != null && support.redissonClient() != null) {
            for(Integer shard : touchedShards) {
                support.cleanupRedisByShard(shard);
                support.redissonClient().getKeys().deleteByPattern("*quota:lock:reaper:{q:" + shard + "}");
            }
        }
        if(support.redissonClient() != null && runId != null) {
            support.redissonClient().getKeys().deleteByPattern("*quota:lock:init:*" + runId + "*");
        }
    }
}
