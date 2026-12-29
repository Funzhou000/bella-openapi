package com.ke.bella.openapi.billing.quota;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyByte;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.redisson.api.RStream;
import org.redisson.api.RedissonClient;
import org.redisson.api.StreamGroup;
import org.redisson.api.StreamInfo;
import org.redisson.api.StreamMessageId;
import org.redisson.client.codec.StringCodec;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;

import com.ke.bella.openapi.db.repo.ApikeyCostLedgerRepo;
import com.ke.bella.openapi.db.repo.ApikeyCostRepo;
import com.ke.bella.openapi.db.repo.BillingOutboxRepo;
import com.ke.bella.openapi.db.repo.QuotaReconcileDiffRepo;
import com.ke.bella.openapi.tables.pojos.ApikeyMonthCostDB;

/**
 * {@link QuotaReconcileService} 单元测试夹具。
 */
public class QuotaReconcileServiceTest {

    private static final String MONTH = "2026-12";
    private static final Instant FIXED_INSTANT = Instant.parse("2026-12-29T05:30:00Z");

    private RedissonClient redissonClient;
    private RStream<String, String> stream;
    private RedisQuotaLedgerService ledgerService;
    private ApikeyCostLedgerRepo ledgerRepo;
    private ApikeyCostRepo apikeyCostRepo;
    private BillingOutboxRepo outboxRepo;
    private QuotaReconcileDiffRepo reconcileDiffRepo;
    private QuotaAkParentResolver akParentResolver;
    private QuotaBillingProperties properties;
    private TransactionTemplate directTxTemplate;
    private Clock fixedClock;
    private QuotaReconcileService service;

    @SuppressWarnings("unchecked")
    @Before
    public void setUp() {
        redissonClient = mock(RedissonClient.class);
        stream = mock(RStream.class);
        ledgerService = mock(RedisQuotaLedgerService.class);
        ledgerRepo = mock(ApikeyCostLedgerRepo.class);
        apikeyCostRepo = mock(ApikeyCostRepo.class);
        outboxRepo = mock(BillingOutboxRepo.class);
        reconcileDiffRepo = mock(QuotaReconcileDiffRepo.class);
        akParentResolver = mock(QuotaAkParentResolver.class);

        properties = new QuotaBillingProperties();
        properties.setShardCount(64);
        properties.getReconcile().setMaxAutoFixCents(new BigDecimal("1000.0000"));
        properties.getReconcile().setMaxAutoFixRatio(new BigDecimal("0.01"));

        directTxTemplate = new TransactionTemplate() {
            @Override
            public <T> T execute(TransactionCallback<T> action) throws TransactionException {
                return action.doInTransaction(null);
            }
        };

        fixedClock = Clock.fixed(FIXED_INSTANT, ZoneId.of("Asia/Shanghai"));
        service = new QuotaReconcileService(
                redissonClient, ledgerService, ledgerRepo, apikeyCostRepo, outboxRepo,
                reconcileDiffRepo, akParentResolver, properties, directTxTemplate, fixedClock);
    }

    @Test
    public void testCompareStreamIds_OrdersById0ThenId1AndNullAsZero() {
        StreamMessageId zero = new StreamMessageId(0, 0);
        StreamMessageId id10_1 = new StreamMessageId(10, 1);
        StreamMessageId id10_2 = new StreamMessageId(10, 2);
        StreamMessageId id11_0 = new StreamMessageId(11, 0);

        assertEquals(0, QuotaReconcileService.compareStreamIds(null, zero));
        assertEquals(0, QuotaReconcileService.compareStreamIds(id10_1, new StreamMessageId(10, 1)));
        assertTrue(QuotaReconcileService.compareStreamIds(id10_1, id10_2) < 0);
        assertTrue(QuotaReconcileService.compareStreamIds(id10_2, id11_0) < 0);
        assertTrue(QuotaReconcileService.compareStreamIds(id11_0, id10_2) > 0);
    }

    @Test
    public void testScheduledReconcileCurrentMonth_DisabledSkipsExecution() {
        properties.getReconcile().setEnabled(false);
        service.scheduledReconcileCurrentMonth();
        verifyNoInteractions(redissonClient, ledgerService, ledgerRepo, apikeyCostRepo,
                outboxRepo, reconcileDiffRepo, akParentResolver);
    }

    @Test
    public void testReconcileInternalLedgerVsSummary_DetectsMissingAndMismatchWithoutOverwriting() {
        // 1. ledgerSums 含 ak-ok=100, ak-mismatch=200, ak-missing-summary=50
        Map<String, BigDecimal> ledgerSums = new HashMap<>();
        ledgerSums.put("ak-ok", new BigDecimal("100.0000"));
        ledgerSums.put("ak-mismatch", new BigDecimal("200.0000"));
        ledgerSums.put("ak-missing-summary", new BigDecimal("50.0000"));
        when(ledgerRepo.sumActualAmountByMonthGroupedByAk(MONTH)).thenReturn(ledgerSums);
        // 2. summaryRows 含 ak-ok=100, ak-mismatch=180, ak-extra-summary=30
        when(apikeyCostRepo.listByMonth(MONTH)).thenReturn(Arrays.asList(
                monthCost("ak-ok", MONTH, "100.0000"),
                monthCost("ak-mismatch", MONTH, "180.0000"),
                monthCost("ak-extra-summary", MONTH, "30.0000")));
        when(reconcileDiffRepo.insertIgnore(
                anyString(), anyString(), anyString(), anyString(), anyString(),
                any(BigDecimal.class), any(BigDecimal.class), any(BigDecimal.class),
                anyByte(), anyString())).thenReturn(true);

        InternalReconcileResult result = service.reconcileInternalLedgerVsSummary(MONTH);

        // 3. 断言 checkedAks=4, matchedAks=1, diffAks=3, diffsRecorded=3
        assertEquals(4, result.getCheckedAks());
        assertEquals(1, result.getMatchedAks());
        assertEquals(3, result.getDiffAks());
        assertEquals(3, result.getDiffsRecorded());
        // 4. 严禁静默覆盖汇总表
        verify(apikeyCostRepo, never()).upsertIncrement(anyString(), anyString(), any(BigDecimal.class));
        verify(apikeyCostRepo, never()).increment(anyString(), anyString(), any(BigDecimal.class));
        verify(apikeyCostRepo, never()).insert(anyString(), anyString());
        // 5. 针对 3 个差异 AK 均以 DIFF_TYPE_LEDGER_SUMMARY_DIFF + STATUS_OPEN 写入工单，ak-ok 不落工单
        verify(reconcileDiffRepo, times(3)).insertIgnore(
                anyString(),
                eq(QuotaReconcileDiffRepo.DIFF_TYPE_LEDGER_SUMMARY_DIFF),
                anyString(),
                eq(MONTH),
                eq(""),
                any(BigDecimal.class),
                any(BigDecimal.class),
                any(BigDecimal.class),
                eq(QuotaReconcileDiffRepo.STATUS_OPEN),
                anyString());
        verify(reconcileDiffRepo, never()).insertIgnore(
                anyString(), anyString(), eq("ak-ok"), anyString(), anyString(),
                any(BigDecimal.class), any(BigDecimal.class), any(BigDecimal.class),
                anyByte(), anyString());
    }

    @Test
    public void testInspectStreamDrain_PendingOrLagNotDrained_AndOrderIsListGroupsBeforeGetInfo() {
        String streamKey = QuotaRedisKeys.commitStreamKey("{q:1}", false);
        String groupName = properties.getStream().getGroupName();
        StreamMessageId id10 = new StreamMessageId(10, 0);
        StreamMessageId id11 = new StreamMessageId(11, 0);
        StreamMessageId id12 = new StreamMessageId(12, 0);

        // 场景 A：pending > 0 -> 未排空，且严格先 listGroups() 后 getInfo()
        stubStreamExistsAndState(streamKey, true, singletonGroup(groupName, 3, id10), buildStreamInfo(5, id10));
        StreamDrainStatus pendingStatus = service.inspectStreamDrain(streamKey);
        assertFalse(pendingStatus.isDrained());
        assertEquals(3, pendingStatus.getPendingCount());
        assertEquals("pending_not_zero", pendingStatus.getReason());
        InOrder order = inOrder(stream);
        order.verify(stream).listGroups();
        order.verify(stream).getInfo();

        // 场景 B：pending == 0 且 lastGeneratedId > lastDeliveredId -> Lag > 0
        stubStreamExistsAndState(streamKey, true, singletonGroup(groupName, 0, id10), buildStreamInfo(2, id11));
        StreamDrainStatus lagStatus = service.inspectStreamDrain(streamKey);
        assertFalse(lagStatus.isDrained());
        assertEquals("lag_not_zero", lagStatus.getReason());

        // 场景 C：消费组尚未创建但 Stream 有未消费消息 -> 未排空
        stubStreamExistsAndState(streamKey, true, Collections.emptyList(), buildStreamInfo(2, id11));
        StreamDrainStatus noGroupStatus = service.inspectStreamDrain(streamKey);
        assertFalse(noGroupStatus.isDrained());
        assertEquals("group_not_created_with_entries", noGroupStatus.getReason());

        // 场景 D：pending == 0 且 lastGeneratedId == lastDeliveredId -> 已排空
        stubStreamExistsAndState(streamKey, true, singletonGroup(groupName, 0, id12), buildStreamInfo(1, id12));
        StreamDrainStatus drainedStatus = service.inspectStreamDrain(streamKey);
        assertTrue(drainedStatus.isDrained());
        assertEquals(0, drainedStatus.getPendingCount());
        assertEquals(id12, drainedStatus.getLastGeneratedId());
    }

    @Test
    public void testReconcileRedisVsMysql_InFlightShardSkipped_AndPostFenceWatermarkChangeSkipped() {
        String groupName = properties.getStream().getGroupName();

        // 场景 A：前置栅栏发现分片 Stream 有 Pending -> 整片跳过，不查余额、不纠偏、不写工单
        String akA = "ak-inflight-a";
        int shardA = QuotaRouteResolver.computeShard(akA, 64);
        String streamKeyA = QuotaRedisKeys.commitStreamKey("{q:" + shardA + "}", false);
        when(apikeyCostRepo.listByMonth(MONTH)).thenReturn(Collections.singletonList(monthCost(akA, MONTH, "500.0000")));
        when(akParentResolver.resolveParentCodes(anyCollection())).thenReturn(Collections.emptyMap());
        stubStreamExistsAndState(streamKeyA, true,
                singletonGroup(groupName, 2, new StreamMessageId(10, 0)),
                buildStreamInfo(2, new StreamMessageId(10, 0)));

        CacheReconcileResult resA = service.reconcileRedisVsMysql(MONTH);
        assertEquals(1, resA.getShardsSkippedInFlight());
        assertEquals(0, resA.getShardsChecked());
        assertEquals(0, resA.getAksChecked());
        assertEquals(0, resA.getAksAutoFixed());
        verifyNoInteractions(ledgerService, reconcileDiffRepo);

        // 场景 B：前置栅栏 drained(lastGen=10-0)，读间隙新写入导致后置复核 lastGen=11-0 -> 安全放弃纠偏
        String akB = "ak-postfence-b";
        int shardB = QuotaRouteResolver.computeShard(akB, 64);
        String hashTagB = "{q:" + shardB + "}";
        String streamKeyB = QuotaRedisKeys.commitStreamKey(hashTagB, false);
        when(apikeyCostRepo.listByMonth(MONTH)).thenReturn(Collections.singletonList(monthCost(akB, MONTH, "10000.0000")));
        when(apikeyCostRepo.queryCost(akB, MONTH)).thenReturn(new BigDecimal("10000.0000"));
        when(ledgerService.readBalanceIfPresent(hashTagB, MONTH, akB, false)).thenReturn(QuotaBalanceSnapshot.builder()
                .akCode(akB)
                .month(MONTH)
                .usedMicroCents(99_500_000L) // 9950.0000 分，制造非 0 差额
                .frozenMicroCents(0L)
                .build());

        StreamMessageId id10 = new StreamMessageId(10, 0);
        StreamMessageId id11 = new StreamMessageId(11, 0);
        doReturn(stream).when(redissonClient).getStream(eq(streamKeyB), eq(StringCodec.INSTANCE));
        when(stream.isExists()).thenReturn(true);
        when(stream.listGroups()).thenReturn(
                singletonGroup(groupName, 0, id10),
                singletonGroup(groupName, 0, id11));
        when(stream.getInfo()).thenReturn(
                buildStreamInfo(1, id10),
                buildStreamInfo(2, id11));

        CacheReconcileResult resB = service.reconcileRedisVsMysql(MONTH);
        assertEquals(1, resB.getShardsChecked());
        assertEquals(1, resB.getAksChecked());
        assertEquals(1, resB.getAksSkippedInFlightAfterRecheck());
        assertEquals(0, resB.getAksAutoFixed());
        assertEquals(0, resB.getAksFuseTripped());
        verify(ledgerService, never()).adjustUsedIfPresent(anyString(), anyString(), anyString(), eq(false), anyLong());
        verifyNoInteractions(reconcileDiffRepo);
    }

    @Test
    public void testReconcileRedisVsMysql_WithinThresholdAutoFixes_AndMissingRedisKeySkipped() {
        String parentAk = "ak-parent-shared";
        int shard = QuotaRouteResolver.computeShard(parentAk, 64);
        String hashTag = "{q:" + shard + "}";
        String streamKey = QuotaRedisKeys.commitStreamKey(hashTag, false);
        String groupName = properties.getStream().getGroupName();
        StreamMessageId id20 = new StreamMessageId(20, 0);

        // 两个子 AK 共用同一父 AK，落入同一分片 {q:shard}
        Map<String, String> parentMap = new HashMap<>();
        parentMap.put("ak-missing", parentAk);
        parentMap.put("ak-fix", parentAk);
        when(akParentResolver.resolveParentCodes(anyCollection())).thenReturn(parentMap);
        when(apikeyCostRepo.listByMonth(MONTH)).thenReturn(Arrays.asList(
                monthCost("ak-missing", MONTH, "1000.0000"),
                monthCost("ak-fix", MONTH, "100000.0000")));

        stubStreamExistsAndState(streamKey, true, singletonGroup(groupName, 0, id20), buildStreamInfo(1, id20));

        // ak-missing：Redis Key 不存在 -> 跳过不建脏 Key
        when(ledgerService.readBalanceIfPresent(hashTag, MONTH, "ak-missing", false)).thenReturn(null);

        // ak-fix：mysql=100000.0000 分(1000元), redis=99500.0000 分 -> delta=+500 分(<=1000分 且 <=100000*1%)
        when(ledgerService.readBalanceIfPresent(hashTag, MONTH, "ak-fix", false)).thenReturn(QuotaBalanceSnapshot.builder()
                .akCode("ak-fix")
                .month(MONTH)
                .usedMicroCents(995_000_000L)
                .frozenMicroCents(0L)
                .build());
        when(apikeyCostRepo.queryCost("ak-fix", MONTH)).thenReturn(new BigDecimal("100000.0000"));
        when(ledgerService.adjustUsedIfPresent(hashTag, MONTH, "ak-fix", false, 5_000_000L))
                .thenReturn(QuotaAdjustResult.builder()
                        .status(QuotaAdjustResult.Status.ADJUSTED)
                        .appliedDeltaMicroCents(5_000_000L)
                        .newUsedMicroCents(1_000_000_000L)
                        .build());
        when(reconcileDiffRepo.insertIgnore(
                anyString(), anyString(), anyString(), anyString(), anyString(),
                any(BigDecimal.class), any(BigDecimal.class), any(BigDecimal.class),
                anyByte(), anyString())).thenReturn(true);

        CacheReconcileResult result = service.reconcileRedisVsMysql(MONTH);

        assertEquals(1, result.getShardsChecked());
        assertEquals(1, result.getAksChecked());
        assertEquals(1, result.getAksSkippedKeyMissing());
        assertEquals(1, result.getAksAutoFixed());
        assertEquals(0, result.getAksFuseTripped());
        assertEquals(1, result.getDiffsRecorded());
        assertEquals(0, result.getFailed());

        verify(ledgerService, never()).adjustUsedIfPresent(eq(hashTag), eq(MONTH), eq("ak-missing"), eq(false), anyLong());
        verify(ledgerService, times(1)).adjustUsedIfPresent(hashTag, MONTH, "ak-fix", false, 5_000_000L);

        ArgumentCaptor<BigDecimal> expectedCap = ArgumentCaptor.forClass(BigDecimal.class);
        ArgumentCaptor<BigDecimal> actualCap = ArgumentCaptor.forClass(BigDecimal.class);
        ArgumentCaptor<BigDecimal> diffCap = ArgumentCaptor.forClass(BigDecimal.class);
        verify(reconcileDiffRepo, times(1)).insertIgnore(
                anyString(),
                eq(QuotaReconcileDiffRepo.DIFF_TYPE_REDIS_MYSQL_DIFF),
                eq("ak-fix"),
                eq(MONTH),
                eq(""),
                expectedCap.capture(),
                actualCap.capture(),
                diffCap.capture(),
                eq(QuotaReconcileDiffRepo.STATUS_AUTO_FIXED),
                anyString());
        assertEquals(0, expectedCap.getValue().compareTo(new BigDecimal("100000.0000")));
        assertEquals(0, actualCap.getValue().compareTo(new BigDecimal("99500.0000")));
        assertEquals(0, diffCap.getValue().compareTo(new BigDecimal("500.0000")));
    }

    @Test
    public void testReconcileRedisVsMysql_ExceedsThresholdOrZeroMysqlTripsFuseWithoutTouchingRedis() {
        // 1. ak-over-cents：mysql=500000.0000, redis=498500.0000（差额 1500 分 > 1000 分上限，虽占比 0.3% < 1%）-> 熔断
        // 2. ak-over-ratio：mysql=5000.0000, redis=4900.0000（差额 100 分 <= 1000 分上限，但占比 2% > 1%）-> 熔断
        // 3. ak-zero-mysql：mysql=0.0000, redis=5.0000（50,000 微厘，差额 -5 分远小于 1000 分，但 mysqlUsed==0）-> 熔断
        properties.setShardCount(1);
        String hashTag = "{q:0}";
        String streamKey = QuotaRedisKeys.commitStreamKey(hashTag, false);
        StreamMessageId id30 = new StreamMessageId(30, 0);
        stubStreamExistsAndState(streamKey, true, singletonGroup(properties.getStream().getGroupName(), 0, id30), buildStreamInfo(1, id30));
        when(akParentResolver.resolveParentCodes(anyCollection())).thenReturn(Collections.emptyMap());
        when(apikeyCostRepo.listByMonth(MONTH)).thenReturn(Arrays.asList(
                monthCost("ak-over-cents", MONTH, "500000.0000"),
                monthCost("ak-over-ratio", MONTH, "5000.0000"),
                monthCost("ak-zero-mysql", MONTH, "0.0000")));
        when(ledgerService.readBalanceIfPresent(hashTag, MONTH, "ak-over-cents", false))
                .thenReturn(QuotaBalanceSnapshot.builder()
                        .akCode("ak-over-cents")
                        .month(MONTH)
                        .usedMicroCents(498_500_0000L)
                        .frozenMicroCents(0L)
                        .build());
        when(ledgerService.readBalanceIfPresent(hashTag, MONTH, "ak-over-ratio", false))
                .thenReturn(QuotaBalanceSnapshot.builder()
                        .akCode("ak-over-ratio")
                        .month(MONTH)
                        .usedMicroCents(49_000_000L)
                        .frozenMicroCents(0L)
                        .build());
        when(ledgerService.readBalanceIfPresent(hashTag, MONTH, "ak-zero-mysql", false))
                .thenReturn(QuotaBalanceSnapshot.builder()
                        .akCode("ak-zero-mysql")
                        .month(MONTH)
                        .usedMicroCents(50_000L)
                        .frozenMicroCents(0L)
                        .build());
        when(reconcileDiffRepo.insertIgnore(
                anyString(), anyString(), anyString(), anyString(), anyString(),
                any(BigDecimal.class), any(BigDecimal.class), any(BigDecimal.class),
                anyByte(), anyString())).thenReturn(true);
        when(apikeyCostRepo.queryCost("ak-over-cents", MONTH)).thenReturn(new BigDecimal("500000.0000"));
        when(apikeyCostRepo.queryCost("ak-over-ratio", MONTH)).thenReturn(new BigDecimal("5000.0000"));
        when(apikeyCostRepo.queryCost("ak-zero-mysql", MONTH)).thenReturn(new BigDecimal("0.0000"));

        CacheReconcileResult result = service.reconcileRedisVsMysql(MONTH);

        assertEquals(1, result.getShardsChecked());
        assertEquals(3, result.getAksChecked());
        assertEquals(0, result.getAksAutoFixed());
        assertEquals(3, result.getAksFuseTripped());
        assertEquals(0, result.getAksSkippedInFlightAfterRecheck());
        assertEquals(3, result.getDiffsRecorded());
        assertEquals(0, result.getFailed());
        verify(ledgerService, never()).adjustUsedIfPresent(anyString(), anyString(), anyString(), eq(false), anyLong());
        verify(reconcileDiffRepo, times(3)).insertIgnore(
                anyString(),
                eq(QuotaReconcileDiffRepo.DIFF_TYPE_REDIS_MYSQL_DIFF),
                anyString(),
                eq(MONTH),
                eq(""),
                any(BigDecimal.class),
                any(BigDecimal.class),
                any(BigDecimal.class),
                eq(QuotaReconcileDiffRepo.STATUS_OPEN),
                anyString());
    }

    @Test
    public void testCompensateMissingBilling_FirstInsertSyncsTxAndRedis_DuplicateAndRedisFailureSafe() {
        // 1. 首次补账（子 AK="ak-z-child"，父 AK="ak-a-parent"，验证 TreeMap 字典序升序加行锁）
        String childAk = "ak-z-child";
        String parentAk = "ak-a-parent";
        int shard = QuotaRouteResolver.computeShard(parentAk, 64);
        String hashTag = "{q:" + shard + "}";
        BigDecimal amountCents = new BigDecimal("25.5000");
        long amountMicroCents = 255_000L;

        QuotaBackfillRequest req1 = QuotaBackfillRequest.builder()
                .requestId("req-bf-1")
                .akCode(childAk)
                .parentAkCode(parentAk)
                .month(MONTH)
                .actualAmountCents(amountCents)
                .endpoint("/v1/chat/completions")
                .model("mock-gpt-4o")
                .channelCode("ch-1")
                .reason("zombie_reclaimed_but_upstream_billed")
                .build();

        when(ledgerRepo.insertIgnore(
                eq("req-bf-1"), eq(childAk), eq(parentAk), eq(MONTH),
                eq("/v1/chat/completions"), eq("mock-gpt-4o"), eq("ch-1"),
                any(BigDecimal.class), any(BigDecimal.class),
                eq(QuotaReconcileService.BILLING_SOURCE_RECONCILE_BACKFILL),
                eq(ApikeyCostLedgerRepo.STATUS_RECONCILE_COMPENSATED))).thenReturn(true);
        when(outboxRepo.insertIgnore(
                anyString(), eq("req-bf-1"), eq(BillingOutboxRepo.EVENT_TYPE_BILLING_SETTLED),
                anyString(), any(LocalDateTime.class))).thenReturn(true);
        when(ledgerService.adjustUsedIfPresent(eq(hashTag), eq(MONTH), anyString(), eq(false), eq(amountMicroCents)))
                .thenReturn(QuotaAdjustResult.builder()
                        .status(QuotaAdjustResult.Status.ADJUSTED)
                        .appliedDeltaMicroCents(amountMicroCents)
                        .newUsedMicroCents(amountMicroCents)
                        .build());

        QuotaBackfillResult res1 = service.compensateMissingBilling(req1);
        assertEquals(QuotaBackfillResult.Status.COMPENSATED, res1.getStatus());
        assertTrue(res1.isLedgerInserted());
        assertEquals(2, res1.getUpdatedMonthRows());
        assertTrue(res1.isOutboxInserted());
        assertTrue(res1.isChildRedisAdjusted());
        assertTrue(res1.isParentRedisAdjusted());

        // 严格验证 TreeMap 升序："ak-a-parent" 先于 "ak-z-child" 调用 upsertIncrement
        InOrder lockOrder = inOrder(apikeyCostRepo);
        lockOrder.verify(apikeyCostRepo).upsertIncrement(eq(parentAk), eq(MONTH), eq(amountCents));
        lockOrder.verify(apikeyCostRepo).upsertIncrement(eq(childAk), eq(MONTH), eq(amountCents));

        // 2. 重复补账：uk_request_id 冲突返回 false -> ALREADY_EXISTS，月汇总/Outbox/Redis 均不再调用
        when(ledgerRepo.insertIgnore(
                eq("req-bf-1"), anyString(), anyString(), anyString(),
                anyString(), anyString(), anyString(),
                any(BigDecimal.class), any(BigDecimal.class), anyString(), anyByte())).thenReturn(false);

        QuotaBackfillResult res2 = service.compensateMissingBilling(req1);
        assertEquals(QuotaBackfillResult.Status.ALREADY_EXISTS, res2.getStatus());
        assertFalse(res2.isLedgerInserted());
        assertEquals(0, res2.getUpdatedMonthRows());
        assertFalse(res2.isOutboxInserted());
        assertFalse(res2.isChildRedisAdjusted());
        assertFalse(res2.isParentRedisAdjusted());
        verify(apikeyCostRepo, times(2)).upsertIncrement(anyString(), anyString(), any(BigDecimal.class));
        verify(outboxRepo, times(1)).insertIgnore(anyString(), anyString(), anyString(), anyString(), any(LocalDateTime.class));
        verify(ledgerService, times(2)).adjustUsedIfPresent(anyString(), anyString(), anyString(), eq(false), anyLong());

        // 3. 首次补账提交成功但 Redis 同步闪断抛异常 -> 不抛错不回滚，返回 COMPENSATED 且 childRedisAdjusted=false
        QuotaBackfillRequest req3 = QuotaBackfillRequest.builder()
                .requestId("req-bf-redis-err")
                .akCode("ak-solo")
                .month(MONTH)
                .actualAmountCents(new BigDecimal("10.0000"))
                .build();
        when(ledgerRepo.insertIgnore(
                eq("req-bf-redis-err"), eq("ak-solo"), eq(""), eq(MONTH),
                eq(""), eq(""), eq(""),
                any(BigDecimal.class), any(BigDecimal.class),
                eq(QuotaReconcileService.BILLING_SOURCE_RECONCILE_BACKFILL),
                eq(ApikeyCostLedgerRepo.STATUS_RECONCILE_COMPENSATED))).thenReturn(true);
        when(outboxRepo.insertIgnore(
                anyString(), eq("req-bf-redis-err"), eq(BillingOutboxRepo.EVENT_TYPE_BILLING_SETTLED),
                anyString(), any(LocalDateTime.class))).thenReturn(true);
        when(ledgerService.adjustUsedIfPresent(anyString(), eq(MONTH), eq("ak-solo"), eq(false), eq(100_000L)))
                .thenThrow(new QuotaLedgerException("redis connection timeout"));

        QuotaBackfillResult res3 = service.compensateMissingBilling(req3);
        assertEquals(QuotaBackfillResult.Status.COMPENSATED, res3.getStatus());
        assertTrue(res3.isLedgerInserted());
        assertEquals(1, res3.getUpdatedMonthRows());
        assertTrue(res3.isOutboxInserted());
        assertFalse(res3.isChildRedisAdjusted());
        assertFalse(res3.isParentRedisAdjusted());
    }

    protected void stubStreamExistsAndState(String streamKey,
            boolean exists,
            List<StreamGroup> groups,
            StreamInfo<String, String> info) {
        doReturn(stream).when(redissonClient).getStream(eq(streamKey), eq(StringCodec.INSTANCE));
        when(stream.isExists()).thenReturn(exists);
        if(exists) {
            when(stream.listGroups()).thenReturn(groups);
            when(stream.getInfo()).thenReturn(info);
        }
    }

    protected static StreamInfo<String, String> buildStreamInfo(int length, StreamMessageId lastGeneratedId) {
        StreamInfo<String, String> info = new StreamInfo<>();
        info.setLength(length);
        info.setLastGeneratedId(lastGeneratedId);
        return info;
    }

    protected static StreamGroup buildStreamGroup(String name, int pending, StreamMessageId lastDeliveredId) {
        return new StreamGroup(name, 1, pending, lastDeliveredId);
    }

    protected static ApikeyMonthCostDB monthCost(String akCode, String month, String amountCents) {
        ApikeyMonthCostDB db = new ApikeyMonthCostDB();
        db.setAkCode(akCode);
        db.setMonth(month);
        db.setAmount(new BigDecimal(amountCents));
        return db;
    }

    protected static List<StreamGroup> singletonGroup(String groupName, int pending, StreamMessageId lastDeliveredId) {
        return Collections.singletonList(buildStreamGroup(groupName, pending, lastDeliveredId));
    }
}
