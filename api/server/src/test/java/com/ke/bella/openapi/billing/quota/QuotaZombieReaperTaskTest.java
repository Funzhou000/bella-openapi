package com.ke.bella.openapi.billing.quota;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyByte;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.redisson.api.RLock;
import org.redisson.api.RScoredSortedSet;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.StringCodec;

import com.ke.bella.openapi.db.repo.QuotaReconcileDiffRepo;

/**
 * {@link QuotaZombieReaperTask} 单元测试夹具。
 */
public class QuotaZombieReaperTaskTest {

    private static final long FIXED_NOW_MS = Instant.parse("2026-12-28T09:00:00Z").toEpochMilli();
    private static final String MONTH = "2026-12";

    private RedissonClient redissonClient;
    private RLock lock;
    private RScoredSortedSet<String> zset;
    private RedisQuotaLedgerService ledgerService;
    private QuotaReconcileDiffRepo reconcileDiffRepo;
    private QuotaBillingProperties properties;
    private Clock fixedClock;
    private QuotaZombieReaperTask task;

    @SuppressWarnings("unchecked")
    @Before
    public void setUp() {
        redissonClient = mock(RedissonClient.class);
        lock = mock(RLock.class);
        zset = mock(RScoredSortedSet.class);
        ledgerService = mock(RedisQuotaLedgerService.class);
        reconcileDiffRepo = mock(QuotaReconcileDiffRepo.class);

        properties = new QuotaBillingProperties();
        properties.setMode(QuotaMode.OFF);
        properties.getReaper().setBatchSize(200);
        properties.getReaper().setLockLeaseSeconds(30);

        fixedClock = Clock.fixed(Instant.ofEpochMilli(FIXED_NOW_MS), ZoneId.of("Asia/Shanghai"));
        task = new QuotaZombieReaperTask(redissonClient, ledgerService, reconcileDiffRepo, properties, fixedClock);
    }

    @Test
    public void testScheduledReapAllShards_DisabledSkipsExecution() {
        properties.getReaper().setEnabled(false);
        task.scheduledReapAllShards();
        verifyNoInteractions(redissonClient, ledgerService, reconcileDiffRepo);
    }

    @Test
    public void testBuildRouteDecision_IgnoresGlobalModeOff() {
        properties.setMode(QuotaMode.OFF);
        QuotaFreezeZSetMember member = QuotaRedisKeys.parseZSetMember("req-1|ak-child|ak-parent|" + MONTH);

        QuotaRouteDecision enforceRoute = task.buildRouteDecision(member, 7, false);
        assertEquals(QuotaMode.ENFORCE, enforceRoute.getMode());
        assertEquals(7, enforceRoute.getShard());
        assertEquals("{q:7}", enforceRoute.getHashTag());
        assertEquals("ak-parent", enforceRoute.getRootAkCode());

        QuotaRouteDecision shadowRoute = task.buildRouteDecision(member, 7, true);
        assertEquals(QuotaMode.SHADOW, shadowRoute.getMode());
        assertEquals(true, shadowRoute.isShadow());
    }

    @Test
    public void testReapShardOnce_LockNotAcquiredSkipsShard() throws Exception {
        stubLockAcquired(3, false, false);

        QuotaReaperResult result = task.reapShardOnce(3, false);

        assertEquals(1, result.getShardsSkippedLocked());
        assertEquals(0, result.getShardsScanned());
        assertEquals(0, result.getExpiredFetched());
        assertEquals(0, result.getReclaimed());
        verify(lock, never()).unlock();
        verifyNoInteractions(zset, ledgerService, reconcileDiffRepo);
    }

    @Test
    public void testReapShardOnce_GenuineZombieRelease_NormalVsShadow() throws Exception {
        int shard = 5;
        String reqId = "req-zombie-1";
        String member = reqId + "|ak-child|ak-parent|" + MONTH;
        long releasedMicroCents = 150_000L; // 15.0000 分

        when(ledgerService.cancel(any(QuotaCancelRequest.class))).thenReturn(QuotaCancelResult.builder()
                .status(QuotaCancelResult.Status.OK)
                .detail("CANCELLED")
                .releasedFrozenMicroCents(releasedMicroCents)
                .transitionedFromFrozen(true)
                .build());
        when(reconcileDiffRepo.insertIgnore(
                anyString(), anyString(), anyString(), anyString(), anyString(),
                any(BigDecimal.class), any(BigDecimal.class), any(BigDecimal.class),
                anyByte(), anyString())).thenReturn(true);

        // 1. 正式分片：释放冻结并幂等落盘 ZOMBIE_TIMEOUT(OPEN) 工单
        stubLockAcquired(shard, false, true);
        stubExpiredMembers(shard, false, Collections.singletonList(member));

        QuotaReaperResult normalResult = task.reapShardOnce(shard, false);

        assertEquals(1, normalResult.getShardsScanned());
        assertEquals(1, normalResult.getExpiredFetched());
        assertEquals(1, normalResult.getReclaimed());
        assertEquals(1, normalResult.getDiffsRecorded());
        assertEquals(0, normalResult.getCleanedStale());
        assertEquals(0, normalResult.getFailed());
        assertEquals(releasedMicroCents, normalResult.getTotalReleasedMicroCents());

        ArgumentCaptor<BigDecimal> expectedCaptor = ArgumentCaptor.forClass(BigDecimal.class);
        ArgumentCaptor<BigDecimal> actualCaptor = ArgumentCaptor.forClass(BigDecimal.class);
        ArgumentCaptor<BigDecimal> diffCaptor = ArgumentCaptor.forClass(BigDecimal.class);
        verify(reconcileDiffRepo, times(1)).insertIgnore(
                eq("ZOMBIE:" + reqId),
                eq(QuotaReconcileDiffRepo.DIFF_TYPE_ZOMBIE_TIMEOUT),
                eq("ak-child"),
                eq(MONTH),
                eq(reqId),
                expectedCaptor.capture(),
                actualCaptor.capture(),
                diffCaptor.capture(),
                eq(QuotaReconcileDiffRepo.STATUS_OPEN),
                anyString());
        assertEquals(0, expectedCaptor.getValue().compareTo(BigDecimal.ZERO));
        assertEquals(0, actualCaptor.getValue().compareTo(new BigDecimal("15.0000")));
        assertEquals(0, diffCaptor.getValue().compareTo(new BigDecimal("-15.0000")));

        // 2. Shadow 分片：正常释放影子冻结，但绝不污染正式工单表
        stubLockAcquired(shard, true, true);
        stubExpiredMembers(shard, true, Collections.singletonList(member));

        QuotaReaperResult shadowResult = task.reapShardOnce(shard, true);

        assertEquals(1, shadowResult.getShardsScanned());
        assertEquals(1, shadowResult.getExpiredFetched());
        assertEquals(1, shadowResult.getReclaimed());
        assertEquals(0, shadowResult.getDiffsRecorded());
        assertEquals(releasedMicroCents, shadowResult.getTotalReleasedMicroCents());
        verifyNoMoreInteractions(reconcileDiffRepo);

        ArgumentCaptor<QuotaCancelRequest> cancelCaptor = ArgumentCaptor.forClass(QuotaCancelRequest.class);
        verify(ledgerService, times(2)).cancel(cancelCaptor.capture());
        List<QuotaCancelRequest> requests = cancelCaptor.getAllValues();
        assertTrue(requests.get(0).isZombie());
        assertEquals(FIXED_NOW_MS, requests.get(0).getNowMs());
        assertEquals(QuotaMode.ENFORCE, requests.get(0).getRoute().getMode());
        assertFalse(requests.get(0).getRoute().isShadow());
        assertTrue(requests.get(1).isZombie());
        assertEquals(FIXED_NOW_MS, requests.get(1).getNowMs());
        assertEquals(QuotaMode.SHADOW, requests.get(1).getRoute().getMode());
        assertTrue(requests.get(1).getRoute().isShadow());

        verify(lock, times(2)).unlock();
    }

    @Test
    public void testReapShardOnce_NotExpiredAndStaleCleanup_NoDuplicateDiff() throws Exception {
        int shard = 2;
        stubLockAcquired(shard, false, true);
        stubExpiredMembers(shard, false, Arrays.asList(
                "req-1|ak-c|ak-p|" + MONTH,
                "req-2|ak-c|ak-p|" + MONTH,
                "req-3|ak-c|ak-p|" + MONTH,
                "req-4|ak-c|ak-p|" + MONTH));

        when(ledgerService.cancel(any(QuotaCancelRequest.class))).thenAnswer(invocation -> {
            QuotaCancelRequest req = invocation.getArgument(0);
            switch (req.getRequestId()) {
                case "req-1":
                    return QuotaCancelResult.builder()
                            .status(QuotaCancelResult.Status.NOT_EXPIRED)
                            .expireAtMs(FIXED_NOW_MS + 60_000L)
                            .build();
                case "req-2":
                    return QuotaCancelResult.builder()
                            .status(QuotaCancelResult.Status.OK)
                            .detail("COMMITTED")
                            .transitionedFromFrozen(false)
                            .build();
                case "req-3":
                    return QuotaCancelResult.builder()
                            .status(QuotaCancelResult.Status.OK)
                            .detail("CANCELLED")
                            .releasedFrozenMicroCents(0L)
                            .transitionedFromFrozen(false)
                            .build();
                case "req-4":
                    return QuotaCancelResult.builder()
                            .status(QuotaCancelResult.Status.OK)
                            .detail("MISSING")
                            .transitionedFromFrozen(false)
                            .build();
                default:
                    throw new IllegalArgumentException("Unexpected requestId: " + req.getRequestId());
            }
        });

        QuotaReaperResult result = task.reapShardOnce(shard, false);

        assertEquals(1, result.getShardsScanned());
        assertEquals(4, result.getExpiredFetched());
        assertEquals(1, result.getNotExpired());
        assertEquals(3, result.getCleanedStale());
        assertEquals(0, result.getReclaimed());
        assertEquals(0, result.getDiffsRecorded());
        assertEquals(0, result.getFailed());
        assertEquals(0L, result.getTotalReleasedMicroCents());
        verifyNoInteractions(reconcileDiffRepo);
        verify(lock).unlock();
    }

    @Test
    public void testReapShardOnce_MalformedMemberIsolated_DoesNotStarveValidMember() throws Exception {
        int shard = 4;
        stubLockAcquired(shard, false, true);
        stubExpiredMembers(shard, false, Arrays.asList(
                "bad|member",
                "req-ok|ak-c|ak-p|" + MONTH));

        when(ledgerService.cancel(any(QuotaCancelRequest.class))).thenReturn(QuotaCancelResult.builder()
                .status(QuotaCancelResult.Status.OK)
                .detail("CANCELLED")
                .releasedFrozenMicroCents(80_000L)
                .transitionedFromFrozen(true)
                .build());
        when(reconcileDiffRepo.insertIgnore(
                anyString(), anyString(), anyString(), anyString(), anyString(),
                any(BigDecimal.class), any(BigDecimal.class), any(BigDecimal.class),
                anyByte(), anyString())).thenReturn(true);

        QuotaReaperResult result = task.reapShardOnce(shard, false);

        assertEquals(1, result.getShardsScanned());
        assertEquals(2, result.getExpiredFetched());
        assertEquals(1, result.getMalformedRemoved());
        assertEquals(1, result.getReclaimed());
        assertEquals(1, result.getDiffsRecorded());
        assertEquals(0, result.getFailed());
        assertEquals(80_000L, result.getTotalReleasedMicroCents());

        verify(zset).remove("bad|member");
        verify(ledgerService, times(1)).cancel(any(QuotaCancelRequest.class));
        verify(reconcileDiffRepo, times(1)).insertIgnore(
                eq("ZOMBIE:req-ok"),
                eq(QuotaReconcileDiffRepo.DIFF_TYPE_ZOMBIE_TIMEOUT),
                eq("ak-c"),
                eq(MONTH),
                eq("req-ok"),
                any(BigDecimal.class),
                any(BigDecimal.class),
                any(BigDecimal.class),
                eq(QuotaReconcileDiffRepo.STATUS_OPEN),
                anyString());
        verify(lock).unlock();
    }

    protected void stubLockAcquired(int shard, boolean shadow, boolean acquired) throws InterruptedException {
        String lockKey = QuotaRedisKeys.reaperLockKey("{q:" + shard + "}", shadow);
        when(redissonClient.getLock(lockKey)).thenReturn(lock);
        when(lock.tryLock(eq(0L), anyLong(), eq(TimeUnit.SECONDS))).thenReturn(acquired);
        when(lock.isHeldByCurrentThread()).thenReturn(acquired);
    }

    protected void stubExpiredMembers(int shard, boolean shadow, Collection<String> members) {
        String zsetKey = QuotaRedisKeys.freezeZSetKey("{q:" + shard + "}", shadow);
        doReturn(zset).when(redissonClient).getScoredSortedSet(eq(zsetKey), eq(StringCodec.INSTANCE));
        when(zset.valueRange(
                eq(Double.NEGATIVE_INFINITY), eq(true),
                eq((double) FIXED_NOW_MS), eq(true),
                eq(0), anyInt())).thenReturn(members);
    }
}
