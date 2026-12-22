package com.ke.bella.openapi.billing.quota;

import com.ke.bella.openapi.script.LuaScriptExecutor;
import com.ke.bella.openapi.script.LuaScriptManager;
import org.apache.commons.lang3.StringUtils;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.redisson.Redisson;
import org.redisson.api.RMap;
import org.redisson.api.RScoredSortedSet;
import org.redisson.api.RStream;
import org.redisson.api.RedissonClient;
import org.redisson.api.StreamMessageId;
import org.redisson.client.codec.StringCodec;
import org.redisson.config.Config;
import org.redisson.config.SingleServerConfig;
import org.springframework.core.io.DefaultResourceLoader;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.fail;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * 基于真实 Redis 6.2 的配额账本 Lua 状态机与并发集成测试。
 * <p>
 * 连接参数优先级：{@code -Dbella.redis.host/port/password} &gt; 环境变量
 * {@code BELLA_REDIS_HOST/PORT/PASSWORD} &gt; 本机 Docker 默认值（{@code 127.0.0.1:16379 / 123456}）。
 * 每条用例独占高位分桶 {@code {q:9xxxxx}} 与唯一 {@code runId}，{@link #tearDown()} 仅精准清理本用例 Key。
 */
public class RedisQuotaLedgerServiceIT {

    private static final String MONTH = "2026-12";
    private static final long YUAN = QuotaAmountConverter.MICRO_CENTS_PER_YUAN;

    private static final AtomicInteger SHARD_SEQ =
            new AtomicInteger(900_000 + (int) (System.currentTimeMillis() % 50_000));

    private static RedissonClient redissonClient;
    private static LuaScriptExecutor luaScriptExecutor;

    private String runId;
    private int testShard;
    private String testHashTag;

    @BeforeClass
    public static void setUpRedis() {
        String host = resolveSetting("bella.redis.host", "BELLA_REDIS_HOST", "127.0.0.1");
        int port = Integer.parseInt(resolveSetting("bella.redis.port", "BELLA_REDIS_PORT", "16379"));
        // 必须按 != null 判定，避免 CI 显式传 BELLA_REDIS_PASSWORD="" 时误回落到默认密码 123456
        String password = resolvePassword();

        Config config = new Config();
        config.setCodec(StringCodec.INSTANCE);
        SingleServerConfig singleServer = config.useSingleServer()
                .setAddress("redis://" + host + ":" + port)
                .setConnectionPoolSize(128)
                .setConnectionMinimumIdleSize(16)
                .setTimeout(5_000);
        if(StringUtils.isNotBlank(password)) {
            singleServer.setPassword(password);
        }

        redissonClient = Redisson.create(config);
        LuaScriptManager scriptManager = new LuaScriptManager(redissonClient, new DefaultResourceLoader(), null);
        luaScriptExecutor = new LuaScriptExecutor(redissonClient, scriptManager);
    }

    @AfterClass
    public static void tearDownRedis() {
        if(redissonClient != null) {
            redissonClient.shutdown();
        }
    }

    @Before
    public void setUp() {
        runId = UUID.randomUUID().toString().replace("-", "").substring(0, 8);
        testShard = SHARD_SEQ.incrementAndGet();
        testHashTag = "{q:" + testShard + "}";
    }

    @After
    public void tearDown() {
        if(redissonClient == null) {
            return;
        }
        redissonClient.getKeys().deleteByPattern("*quota:" + testHashTag + ":*");
        redissonClient.getKeys().deleteByPattern("*quota:lock:init:*" + runId + "*");
        redissonClient.getKeys().deleteByPattern("*quota:lock:reaper:" + testHashTag + "*");
    }

    @Test
    public void testNormalFreezeAndCommit_ActualExceedsFrozenAndQuota_AndReplayIdempotent() {
        RedisQuotaLedgerService service = createService((ak, month) -> BigDecimal.ZERO);
        String childAk = "ak-child-" + runId;
        String parentAk = "ak-parent-" + runId;
        String requestId = "req-norm-" + runId;
        QuotaRouteDecision route = buildRoute(childAk, parentAk, QuotaMode.ENFORCE);
        long expireAt = System.currentTimeMillis() + 300_000L;

        // 1. 冷启动 FREEZE 1 元（子额度 2 元，父额度 5 元）
        QuotaFreezeResult firstFreeze = service.freeze(QuotaFreezeRequest.builder()
                .route(route)
                .requestId(requestId)
                .month(MONTH)
                .frozenMicroCents(YUAN)
                .childQuotaMicroCents(2 * YUAN)
                .parentQuotaMicroCents(5 * YUAN)
                .expireAtMs(expireAt)
                .build());
        assertTrue(firstFreeze.isFrozen());
        assertEquals(YUAN, firstFreeze.getFrozenMicroCents());

        // 2. 重复 FREEZE 幂等拦截
        QuotaFreezeResult dupFreeze = service.freeze(QuotaFreezeRequest.builder()
                .route(route)
                .requestId(requestId)
                .month(MONTH)
                .frozenMicroCents(YUAN)
                .childQuotaMicroCents(2 * YUAN)
                .parentQuotaMicroCents(5 * YUAN)
                .expireAtMs(expireAt)
                .build());
        assertTrue(dupFreeze.isAlreadyExists());
        assertEquals("FROZEN", dupFreeze.getExistingStatus());

        // 3. COMMIT 实账 3 元（同时大于 frozen 1 元 和 childQuota 2 元，必须无条件按实账入账）
        QuotaCommitResult commit = service.commit(QuotaCommitRequest.builder()
                .route(route)
                .requestId(requestId)
                .month(MONTH)
                .actualMicroCents(3 * YUAN)
                .billingSource("UPSTREAM_USAGE")
                .build());
        assertEquals(QuotaCommitResult.Status.OK, commit.getStatus());
        assertFalse(commit.needsReconcileAlert());
        assertEquals(YUAN, commit.getFrozenMicroCents());
        assertEquals(3 * YUAN, commit.getActualMicroCents());

        QuotaBalanceSnapshot childBal = service.readBalance(route, childAk, MONTH);
        QuotaBalanceSnapshot parentBal = service.readBalance(route, parentAk, MONTH);
        assertEquals(3 * YUAN, childBal.getUsedMicroCents());
        assertEquals(0L, childBal.getFrozenMicroCents());
        assertEquals(3 * YUAN, parentBal.getUsedMicroCents());
        assertEquals(0L, parentBal.getFrozenMicroCents());

        RScoredSortedSet<String> zset = redissonClient.getScoredSortedSet(QuotaRedisKeys.freezeZSetKey(route), StringCodec.INSTANCE);
        assertEquals(0, zset.size());

        RStream<String, String> stream = redissonClient.getStream(QuotaRedisKeys.commitStreamKey(route), StringCodec.INSTANCE);
        Map<StreamMessageId, Map<String, String>> entries = stream.range(StreamMessageId.MIN, StreamMessageId.MAX);
        assertEquals(1, entries.size());
        Map<String, String> msg = entries.values().iterator().next();
        assertEquals(requestId, msg.get("requestId"));
        assertEquals(childAk, msg.get("akCode"));
        assertEquals(parentAk, msg.get("parentAk"));
        assertEquals(MONTH, msg.get("month"));
        assertEquals(String.valueOf(YUAN), msg.get("frozenAmt"));
        assertEquals(String.valueOf(3 * YUAN), msg.get("actualAmt"));
        assertEquals("NORMAL", msg.get("commitType"));
        assertEquals("UPSTREAM_USAGE", msg.get("billingSource"));

        // 4. 重复 COMMIT 幂等返回，不二次累加也不重复 XADD
        QuotaCommitResult dupCommit = service.commit(QuotaCommitRequest.builder()
                .route(route)
                .requestId(requestId)
                .month(MONTH)
                .actualMicroCents(3 * YUAN)
                .billingSource("UPSTREAM_USAGE")
                .build());
        assertEquals(QuotaCommitResult.Status.IDEMPOTENT_OK, dupCommit.getStatus());
        assertEquals(3 * YUAN, service.readBalance(route, childAk, MONTH).getUsedMicroCents());
        assertEquals(1L, stream.size());
    }

    @Test
    public void testActiveCancelAndZombieCancelExpirationGuard() {
        RedisQuotaLedgerService service = createService((ak, month) -> BigDecimal.ZERO);
        String childAk = "ak-cancel-c-" + runId;
        String parentAk = "ak-cancel-p-" + runId;
        QuotaRouteDecision route = buildRoute(childAk, parentAk, QuotaMode.ENFORCE);
        long now = System.currentTimeMillis();
        long expireAt = now + 60_000L;

        // A. 主动 CANCEL 未过期也立即释放
        String activeReq = "req-act-" + runId;
        service.freeze(QuotaFreezeRequest.builder()
                .route(route)
                .requestId(activeReq)
                .month(MONTH)
                .frozenMicroCents(YUAN)
                .childQuotaMicroCents(10 * YUAN)
                .parentQuotaMicroCents(10 * YUAN)
                .expireAtMs(expireAt)
                .build());

        QuotaCancelResult activeCancel = service.cancel(QuotaCancelRequest.builder()
                .route(route)
                .requestId(activeReq)
                .month(MONTH)
                .zombie(false)
                .nowMs(now)
                .build());
        assertEquals(QuotaCancelResult.Status.OK, activeCancel.getStatus());
        assertEquals("CANCELLED", activeCancel.getDetail());
        assertEquals(YUAN, activeCancel.getReleasedFrozenMicroCents());
        assertEquals(0L, service.readBalance(route, childAk, MONTH).getFrozenMicroCents());
        assertEquals(0L, service.readBalance(route, parentAk, MONTH).getFrozenMicroCents());

        // 重复 CANCEL 幂等返回
        QuotaCancelResult dupCancel = service.cancel(QuotaCancelRequest.builder()
                .route(route)
                .requestId(activeReq)
                .month(MONTH)
                .zombie(false)
                .nowMs(now)
                .build());
        assertEquals(QuotaCancelResult.Status.OK, dupCancel.getStatus());
        assertEquals("CANCELLED", dupCancel.getDetail());
        assertEquals(0L, dupCancel.getReleasedFrozenMicroCents());

        // B. 僵尸 CANCEL_ZOMBIE：未过期拒释放，到期后正常释放
        String zombieReq = "req-zmb-" + runId;
        service.freeze(QuotaFreezeRequest.builder()
                .route(route)
                .requestId(zombieReq)
                .month(MONTH)
                .frozenMicroCents(2 * YUAN)
                .childQuotaMicroCents(10 * YUAN)
                .parentQuotaMicroCents(10 * YUAN)
                .expireAtMs(expireAt)
                .build());

        QuotaCancelResult notExpired = service.cancel(QuotaCancelRequest.builder()
                .route(route)
                .requestId(zombieReq)
                .month(MONTH)
                .zombie(true)
                .nowMs(expireAt - 1L)
                .build());
        assertEquals(QuotaCancelResult.Status.NOT_EXPIRED, notExpired.getStatus());
        assertEquals(expireAt, notExpired.getExpireAtMs());
        assertEquals(2 * YUAN, service.readBalance(route, childAk, MONTH).getFrozenMicroCents());

        RScoredSortedSet<String> zset = redissonClient.getScoredSortedSet(QuotaRedisKeys.freezeZSetKey(route), StringCodec.INSTANCE);
        assertEquals(1, zset.size());

        QuotaCancelResult expired = service.cancel(QuotaCancelRequest.builder()
                .route(route)
                .requestId(zombieReq)
                .month(MONTH)
                .zombie(true)
                .nowMs(expireAt)
                .build());
        assertEquals(QuotaCancelResult.Status.OK, expired.getStatus());
        assertEquals("CANCELLED", expired.getDetail());
        assertEquals(2 * YUAN, expired.getReleasedFrozenMicroCents());
        assertEquals(0L, service.readBalance(route, childAk, MONTH).getFrozenMicroCents());
        assertEquals(0L, service.readBalance(route, parentAk, MONTH).getFrozenMicroCents());
        assertEquals(0, zset.size());
    }

    @Test
    public void testLateCommitAfterZombieCancel() {
        RedisQuotaLedgerService service = createService((ak, month) -> BigDecimal.ZERO);
        String childAk = "ak-late-c-" + runId;
        String parentAk = "ak-late-p-" + runId;
        String requestId = "req-late-" + runId;
        QuotaRouteDecision route = buildRoute(childAk, parentAk, QuotaMode.ENFORCE);
        long expireAt = System.currentTimeMillis() + 10_000L;

        service.freeze(QuotaFreezeRequest.builder()
                .route(route)
                .requestId(requestId)
                .month(MONTH)
                .frozenMicroCents(2 * YUAN)
                .childQuotaMicroCents(10 * YUAN)
                .parentQuotaMicroCents(10 * YUAN)
                .expireAtMs(expireAt)
                .build());

        service.cancel(QuotaCancelRequest.builder()
                .route(route)
                .requestId(requestId)
                .month(MONTH)
                .zombie(true)
                .nowMs(expireAt + 1_000L)
                .build());

        long actual = 1_500_000L; // 1.5 元
        QuotaCommitResult late = service.commit(QuotaCommitRequest.builder()
                .route(route)
                .requestId(requestId)
                .month(MONTH)
                .actualMicroCents(actual)
                .billingSource("UPSTREAM_USAGE")
                .build());
        assertEquals(QuotaCommitResult.Status.LATE_COMMITTED, late.getStatus());
        assertTrue(late.needsReconcileAlert());
        assertEquals(2 * YUAN, late.getFrozenMicroCents());
        assertEquals(actual, late.getActualMicroCents());

        // frozen 已提前释放，迟到提交绝不能把 frozen 扣成负数
        assertEquals(0L, service.readBalance(route, childAk, MONTH).getFrozenMicroCents());
        assertEquals(0L, service.readBalance(route, parentAk, MONTH).getFrozenMicroCents());
        assertEquals(actual, service.readBalance(route, childAk, MONTH).getUsedMicroCents());
        assertEquals(actual, service.readBalance(route, parentAk, MONTH).getUsedMicroCents());

        RStream<String, String> stream = redissonClient.getStream(QuotaRedisKeys.commitStreamKey(route), StringCodec.INSTANCE);
        Map<StreamMessageId, Map<String, String>> entries = stream.range(StreamMessageId.MIN, StreamMessageId.MAX);
        assertEquals(1, entries.size());
        assertEquals("LATE_COMMIT", entries.values().iterator().next().get("commitType"));
    }

    @Test
    public void testOrphanCommitWhenReqKeyMissing() {
        RedisQuotaLedgerService service = createService((ak, month) -> new BigDecimal("100.0000")); // 1 元
        String childAk = "ak-orphan-c-" + runId;
        String parentAk = "ak-orphan-p-" + runId;
        String requestId = "req-orphan-" + runId;
        QuotaRouteDecision route = buildRoute(childAk, parentAk, QuotaMode.ENFORCE);

        service.readBalance(route, childAk, MONTH);
        service.readBalance(route, parentAk, MONTH);

        long actual = 500_000L; // 0.5 元
        QuotaCommitResult orphan = service.commit(QuotaCommitRequest.builder()
                .route(route)
                .requestId(requestId)
                .month(MONTH)
                .actualMicroCents(actual)
                .billingSource("ESTIMATED_ON_ABORT")
                .build());
        assertEquals(QuotaCommitResult.Status.ORPHAN_COMMITTED, orphan.getStatus());
        assertTrue(orphan.needsReconcileAlert());
        assertEquals(0L, orphan.getFrozenMicroCents());
        assertEquals(actual, orphan.getActualMicroCents());

        assertEquals(1_500_000L, service.readBalance(route, childAk, MONTH).getUsedMicroCents());
        assertEquals(0L, service.readBalance(route, childAk, MONTH).getFrozenMicroCents());
        assertEquals(1_500_000L, service.readBalance(route, parentAk, MONTH).getUsedMicroCents());
        assertEquals(0L, service.readBalance(route, parentAk, MONTH).getFrozenMicroCents());

        RMap<String, String> reqMap = redissonClient.getMap(QuotaRedisKeys.requestKey(route, MONTH, requestId), StringCodec.INSTANCE);
        assertEquals("COMMITTED", reqMap.get("status"));
        assertTrue(reqMap.remainTimeToLive() > 0L);

        RStream<String, String> stream = redissonClient.getStream(QuotaRedisKeys.commitStreamKey(route), StringCodec.INSTANCE);
        Map<StreamMessageId, Map<String, String>> entries = stream.range(StreamMessageId.MIN, StreamMessageId.MAX);
        assertEquals(1, entries.size());
        Map<String, String> msg = entries.values().iterator().next();
        assertEquals("ORPHAN_COMMIT", msg.get("commitType"));
        assertEquals("0", msg.get("frozenAmt"));
        assertEquals(String.valueOf(actual), msg.get("actualAmt"));

        // 重放必须幂等
        QuotaCommitResult replay = service.commit(QuotaCommitRequest.builder()
                .route(route)
                .requestId(requestId)
                .month(MONTH)
                .actualMicroCents(actual)
                .billingSource("ESTIMATED_ON_ABORT")
                .build());
        assertEquals(QuotaCommitResult.Status.IDEMPOTENT_OK, replay.getStatus());
        assertEquals(1_500_000L, service.readBalance(route, childAk, MONTH).getUsedMicroCents());
        assertEquals(1L, stream.size());
    }

    @Test
    public void testDirectCommit_ColdStartAndReplayIdempotent() {
        RedisQuotaLedgerService service = createService((ak, month) -> new BigDecimal("200.0000")); // 2 元
        String soloAk = "ak-direct-" + runId;
        String requestId = "req-direct-" + runId;
        QuotaRouteDecision route = buildRoute(soloAk, "", QuotaMode.ENFORCE);

        long actual = 800_000L; // 0.8 元
        QuotaDirectCommitResult first = service.directCommit(QuotaDirectCommitRequest.builder()
                .route(route)
                .requestId(requestId)
                .month(MONTH)
                .actualMicroCents(actual)
                .billingSource("UPSTREAM_USAGE")
                .build());
        assertEquals(QuotaDirectCommitResult.Status.OK, first.getStatus());
        assertEquals(actual, first.getActualMicroCents());

        QuotaBalanceSnapshot bal = service.readBalance(route, soloAk, MONTH);
        assertEquals(2_800_000L, bal.getUsedMicroCents());
        assertEquals(0L, bal.getFrozenMicroCents());

        RStream<String, String> stream = redissonClient.getStream(QuotaRedisKeys.commitStreamKey(route), StringCodec.INSTANCE);
        Map<StreamMessageId, Map<String, String>> entries = stream.range(StreamMessageId.MIN, StreamMessageId.MAX);
        assertEquals(1, entries.size());
        assertEquals("DIRECT_NO_FREEZE", entries.values().iterator().next().get("commitType"));

        QuotaDirectCommitResult replay = service.directCommit(QuotaDirectCommitRequest.builder()
                .route(route)
                .requestId(requestId)
                .month(MONTH)
                .actualMicroCents(actual)
                .billingSource("UPSTREAM_USAGE")
                .build());
        assertEquals(QuotaDirectCommitResult.Status.IDEMPOTENT_OK, replay.getStatus());
        assertEquals(2_800_000L, service.readBalance(route, soloAk, MONTH).getUsedMicroCents());
        assertEquals(1L, stream.size());
    }

    @Test
    public void testShadowModeIsolation_NeverWritesStreamOrFormalKeys() {
        RedisQuotaLedgerService service = createService((ak, month) -> BigDecimal.ZERO);
        String childAk = "ak-shd-c-" + runId;
        String parentAk = "ak-shd-p-" + runId;
        QuotaRouteDecision shadowRoute = buildRoute(childAk, parentAk, QuotaMode.SHADOW);
        long expireAt = System.currentTimeMillis() + 300_000L;

        service.freeze(QuotaFreezeRequest.builder()
                .route(shadowRoute)
                .requestId("req-shd-1-" + runId)
                .month(MONTH)
                .frozenMicroCents(YUAN)
                .childQuotaMicroCents(10 * YUAN)
                .parentQuotaMicroCents(10 * YUAN)
                .expireAtMs(expireAt)
                .build());
        service.commit(QuotaCommitRequest.builder()
                .route(shadowRoute)
                .requestId("req-shd-1-" + runId)
                .month(MONTH)
                .actualMicroCents(600_000L)
                .billingSource("UPSTREAM_USAGE")
                .build());
        service.directCommit(QuotaDirectCommitRequest.builder()
                .route(shadowRoute)
                .requestId("req-shd-2-" + runId)
                .month(MONTH)
                .actualMicroCents(400_000L)
                .billingSource("UPSTREAM_USAGE")
                .build());

        assertEquals(YUAN, service.readBalance(shadowRoute, childAk, MONTH).getUsedMicroCents());
        assertEquals(0L, service.readBalance(shadowRoute, childAk, MONTH).getFrozenMicroCents());
        assertEquals(0L, redissonClient.getStream(QuotaRedisKeys.commitStreamKey(shadowRoute), StringCodec.INSTANCE).size());

        assertEquals(0L, redissonClient.getKeys().countExists(
                QuotaRedisKeys.balanceKey(testHashTag, MONTH, childAk, false),
                QuotaRedisKeys.balanceKey(testHashTag, MONTH, parentAk, false),
                QuotaRedisKeys.freezeZSetKey(testHashTag, false),
                QuotaRedisKeys.commitStreamKey(testHashTag, false)));
    }

    @Test
    public void testZeroQuotaChildAk_ChecksParentAndTracksChildStats_ZeroSideEffectOnReject() {
        RedisQuotaLedgerService service = createService((ak, month) -> BigDecimal.ZERO);
        String childAk = "ak-zero-c-" + runId;
        String parentAk = "ak-zero-p-" + runId;
        QuotaRouteDecision route = buildRoute(childAk, parentAk, QuotaMode.ENFORCE);
        long expireAt = System.currentTimeMillis() + 300_000L;

        QuotaFreezeResult first = service.freeze(QuotaFreezeRequest.builder()
                .route(route)
                .requestId("req-zero-1-" + runId)
                .month(MONTH)
                .frozenMicroCents(2 * YUAN)
                .childQuotaMicroCents(0L)
                .parentQuotaMicroCents(5 * YUAN)
                .expireAtMs(expireAt)
                .build());
        assertTrue(first.isFrozen());
        assertEquals(2 * YUAN, service.readBalance(route, childAk, MONTH).getFrozenMicroCents());
        assertEquals(2 * YUAN, service.readBalance(route, parentAk, MONTH).getFrozenMicroCents());

        QuotaFreezeResult rejected = service.freeze(QuotaFreezeRequest.builder()
                .route(route)
                .requestId("req-zero-2-" + runId)
                .month(MONTH)
                .frozenMicroCents(4 * YUAN)
                .childQuotaMicroCents(0L)
                .parentQuotaMicroCents(5 * YUAN)
                .expireAtMs(expireAt)
                .build());
        assertEquals(QuotaFreezeResult.Status.REJECT_PARENT_QUOTA, rejected.getStatus());
        assertEquals(2 * YUAN, rejected.getCurrentFrozenMicroCents());
        // 被拒后子/父账本必须零副作用
        assertEquals(2 * YUAN, service.readBalance(route, childAk, MONTH).getFrozenMicroCents());
        assertEquals(2 * YUAN, service.readBalance(route, parentAk, MONTH).getFrozenMicroCents());
    }

    @Test
    public void testNoScriptAutoReloadAfterRedisScriptFlush() {
        RedisQuotaLedgerService service = createService((ak, month) -> BigDecimal.ZERO);
        String soloAk = "ak-noscript-" + runId;
        QuotaRouteDecision route = buildRoute(soloAk, "", QuotaMode.ENFORCE);
        long expireAt = System.currentTimeMillis() + 300_000L;

        QuotaFreezeResult first = service.freeze(QuotaFreezeRequest.builder()
                .route(route)
                .requestId("req-ns-1-" + runId)
                .month(MONTH)
                .frozenMicroCents(YUAN)
                .childQuotaMicroCents(10 * YUAN)
                .parentQuotaMicroCents(0L)
                .expireAtMs(expireAt)
                .build());
        assertTrue(first.isFrozen());

        // 清空 Redis 脚本缓存，模拟 Redis 重启/SCRIPT FLUSH，触发 NOSCRIPT 自动重载重试
        redissonClient.getScript(StringCodec.INSTANCE).scriptFlush();

        QuotaCommitResult commit = service.commit(QuotaCommitRequest.builder()
                .route(route)
                .requestId("req-ns-1-" + runId)
                .month(MONTH)
                .actualMicroCents(YUAN)
                .billingSource("UPSTREAM_USAGE")
                .build());
        assertEquals(QuotaCommitResult.Status.OK, commit.getStatus());

        QuotaFreezeResult second = service.freeze(QuotaFreezeRequest.builder()
                .route(route)
                .requestId("req-ns-2-" + runId)
                .month(MONTH)
                .frozenMicroCents(YUAN)
                .childQuotaMicroCents(10 * YUAN)
                .parentQuotaMicroCents(0L)
                .expireAtMs(expireAt)
                .build());
        assertTrue(second.isFrozen());
    }

    /**
     * 100 线程并发 FREEZE（子额度瓶颈：子 50 元 / 父 100 元，100 次各冻 1 元）。
     * 验证严格成功 50、拒 50、父子账本零超扣且过期索引数量严格一致。
     */
    @Test
    public void testConcurrentFreeze_100Threads_ChildQuotaBottleneck() throws Exception {
        RedisQuotaLedgerService service = createService((ak, month) -> BigDecimal.ZERO);
        String childAk = "ak-c50-c-" + runId;
        String parentAk = "ak-c50-p-" + runId;

        int threads = 100;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        QuotaRouteDecision route = buildRoute(childAk, parentAk, QuotaMode.ENFORCE);
        long expireAt = System.currentTimeMillis() + 300_000L;
        CountDownLatch readyLatch = new CountDownLatch(threads);
        CountDownLatch startGate = new CountDownLatch(1);
        List<Future<QuotaFreezeResult>> futures = new ArrayList<>(threads);

        try {
            for (int i = 0; i < threads; i++) {
                final int idx = i;
                futures.add(pool.submit(() -> {
                    readyLatch.countDown();
                    if(!startGate.await(10, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("startGate timeout");
                    }
                    return service.freeze(QuotaFreezeRequest.builder()
                            .route(route)
                            .requestId("req-c50-" + idx + "-" + runId)
                            .month(MONTH)
                            .frozenMicroCents(YUAN)
                            .childQuotaMicroCents(50 * YUAN)
                            .parentQuotaMicroCents(100 * YUAN)
                            .expireAtMs(expireAt)
                            .build());
                }));
            }

            assertTrue("workers not ready in time", readyLatch.await(10, TimeUnit.SECONDS));
            startGate.countDown();

            int ok = 0;
            int rj = 0;
            for (Future<QuotaFreezeResult> future : futures) {
                QuotaFreezeResult res = future.get(15, TimeUnit.SECONDS);
                QuotaFreezeResult.Status status = res.getStatus();
                if(status == QuotaFreezeResult.Status.OK) {
                    ok += 1;
                } else if(status == QuotaFreezeResult.Status.REJECT_CHILD_QUOTA) {
                    rj += 1;
                } else {
                    fail("Unexpected status: " + status);
                }
            }
            assertEquals(50, ok);
            assertEquals(50, rj);
            QuotaBalanceSnapshot bal = service.readBalance(route, parentAk, MONTH);
            assertEquals(50L * YUAN, bal.getFrozenMicroCents());
            assertEquals(0L, bal.getUsedMicroCents());
            QuotaBalanceSnapshot childBal = service.readBalance(route, childAk, MONTH);
            assertEquals(50L * YUAN, childBal.getFrozenMicroCents());
            assertEquals(0L, childBal.getUsedMicroCents());
            assertEquals(50, redissonClient.getScoredSortedSet(QuotaRedisKeys.freezeZSetKey(route), StringCodec.INSTANCE).size());
        } finally {
            pool.shutdownNow();
        }
    }

    /**
     * 120 线程双子 AK 并发 FREEZE（父额度瓶颈：2 个子 AK 各 80 元，共享父额度 100 元，各 60 线程各冻 1 元）。
     * 验证父额度防超扣且被拒请求不会在子账本留下脏冻结。
     */
    @Test
    public void testConcurrentFreeze_120Threads_TwoChildrenParentQuotaBottleneck() throws Exception {
        RedisQuotaLedgerService service = createService((ak, month) -> BigDecimal.ZERO);
        String child1Ak = "ak-p100-c1-" + runId;
        String child2Ak = "ak-p100-c2-" + runId;
        String parentAk = "ak-p100-p-" + runId;
        QuotaRouteDecision child1Route = buildRoute(child1Ak, parentAk, QuotaMode.ENFORCE);
        QuotaRouteDecision child2Route = buildRoute(child2Ak, parentAk, QuotaMode.ENFORCE);
        long expireAt = System.currentTimeMillis() + 300_000L;

        int threads = 120;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch readyLatch = new CountDownLatch(threads);
        CountDownLatch startGate = new CountDownLatch(1);
        List<Future<QuotaFreezeResult>> futures = new ArrayList<>(threads);

        try {
            for (int i = 0; i < threads; i++) {
                final int idx = i;
                final QuotaRouteDecision targetRoute = idx < 60 ? child1Route : child2Route;
                futures.add(pool.submit(() -> {
                    readyLatch.countDown();
                    if(!startGate.await(10, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("startGate timeout");
                    }
                    return service.freeze(QuotaFreezeRequest.builder()
                            .route(targetRoute)
                            .requestId("req-p100-" + idx + "-" + runId)
                            .month(MONTH)
                            .frozenMicroCents(YUAN)
                            .childQuotaMicroCents(80 * YUAN)
                            .parentQuotaMicroCents(100 * YUAN)
                            .expireAtMs(expireAt)
                            .build());
                }));
            }

            assertTrue("workers not ready in time", readyLatch.await(10, TimeUnit.SECONDS));
            startGate.countDown();

            int okCount = 0;
            int rejectParentCount = 0;
            for (Future<QuotaFreezeResult> future : futures) {
                QuotaFreezeResult res = future.get(15, TimeUnit.SECONDS);
                QuotaFreezeResult.Status status = res.getStatus();
                if(status == QuotaFreezeResult.Status.OK) {
                    okCount++;
                } else if(status == QuotaFreezeResult.Status.REJECT_PARENT_QUOTA) {
                    rejectParentCount++;
                } else {
                    fail("Unexpected status: " + status);
                }
            }

            assertEquals(100, okCount);
            assertEquals(20, rejectParentCount);

            QuotaBalanceSnapshot child1Bal = service.readBalance(child1Route, child1Ak, MONTH);
            QuotaBalanceSnapshot child2Bal = service.readBalance(child2Route, child2Ak, MONTH);
            QuotaBalanceSnapshot parentBal = service.readBalance(child1Route, parentAk, MONTH);

            assertEquals(100 * YUAN, child1Bal.getFrozenMicroCents() + child2Bal.getFrozenMicroCents());
            assertEquals(100 * YUAN, parentBal.getFrozenMicroCents());
            assertEquals(0L, child1Bal.getUsedMicroCents());
            assertEquals(0L, child2Bal.getUsedMicroCents());
            assertEquals(0L, parentBal.getUsedMicroCents());
            assertTrue(child1Bal.getFrozenMicroCents() <= 60 * YUAN);
            assertTrue(child2Bal.getFrozenMicroCents() <= 60 * YUAN);
            assertEquals(100, redissonClient.getScoredSortedSet(QuotaRedisKeys.freezeZSetKey(child1Route), StringCodec.INSTANCE).size());
        } finally {
            pool.shutdownNow();
        }
    }

    /**
     * 50 线程冷启动击穿测试：验证 RLock + Double-Check 使子/父 DB 回源严格各仅 1 次，且无缓存倒挂。
     */
    @Test
    public void testConcurrentColdStart_50Threads_SingleDbBacksourceAndNoCacheInversion() throws Exception {
        String childAk = "ak-cold-c-" + runId;
        String parentAk = "ak-cold-p-" + runId;
        QuotaRouteDecision route = buildRoute(childAk, parentAk, QuotaMode.ENFORCE);
        AtomicInteger childDbCalls = new AtomicInteger(0);
        AtomicInteger parentDbCalls = new AtomicInteger(0);

        RedisQuotaLedgerService service = createService((ak, month) -> {
            try {
                Thread.sleep(30L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException("Interrupted in mock DB loader", e);
            }
            if(childAk.equals(ak)) {
                childDbCalls.incrementAndGet();
                return new BigDecimal("1000.0000"); // 10 元
            }
            if(parentAk.equals(ak)) {
                parentDbCalls.incrementAndGet();
                return new BigDecimal("2000.0000"); // 20 元
            }
            throw new IllegalArgumentException("Unexpected akCode: " + ak);
        });

        // 发枪前确认子/父账本均为空，确保 50 线程面对真正的冷启动
        assertEquals(0L, redissonClient.getKeys().countExists(
                QuotaRedisKeys.childBalanceKey(route, MONTH),
                QuotaRedisKeys.parentBalanceKey(route, MONTH)));

        long expireAt = System.currentTimeMillis() + 300_000L;
        int threads = 50;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch readyLatch = new CountDownLatch(threads);
        CountDownLatch startGate = new CountDownLatch(1);
        List<Future<QuotaFreezeResult>> futures = new ArrayList<>(threads);

        try {
            for (int i = 0; i < threads; i++) {
                final int idx = i;
                futures.add(pool.submit(() -> {
                    readyLatch.countDown();
                    if(!startGate.await(10, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("startGate timeout");
                    }
                    return service.freeze(QuotaFreezeRequest.builder()
                            .route(route)
                            .requestId("req-cold-" + idx + "-" + runId)
                            .month(MONTH)
                            .frozenMicroCents(YUAN)
                            .childQuotaMicroCents(100 * YUAN)
                            .parentQuotaMicroCents(200 * YUAN)
                            .expireAtMs(expireAt)
                            .build());
                }));
            }

            assertTrue("workers not ready in time", readyLatch.await(10, TimeUnit.SECONDS));
            startGate.countDown();

            for (Future<QuotaFreezeResult> future : futures) {
                QuotaFreezeResult res = future.get(15, TimeUnit.SECONDS);
                assertEquals(QuotaFreezeResult.Status.OK, res.getStatus());
            }

            assertEquals(1, childDbCalls.get());
            assertEquals(1, parentDbCalls.get());

            QuotaBalanceSnapshot childBal = service.readBalance(route, childAk, MONTH);
            QuotaBalanceSnapshot parentBal = service.readBalance(route, parentAk, MONTH);
            assertEquals(10 * YUAN, childBal.getUsedMicroCents());
            assertEquals(50 * YUAN, childBal.getFrozenMicroCents());
            assertEquals(20 * YUAN, parentBal.getUsedMicroCents());
            assertEquals(50 * YUAN, parentBal.getFrozenMicroCents());
            assertEquals(50, redissonClient.getScoredSortedSet(QuotaRedisKeys.freezeZSetKey(route), StringCodec.INSTANCE).size());
        } finally {
            pool.shutdownNow();
        }
    }

    private RedisQuotaLedgerService createService(QuotaDbCostLoader dbCostLoader) {
        return new RedisQuotaLedgerService(redissonClient, luaScriptExecutor, dbCostLoader);
    }

    private QuotaRouteDecision buildRoute(String akCode, String parentAkCode, QuotaMode mode) {
        String normalizedParent = StringUtils.isBlank(parentAkCode) ? "" : parentAkCode;
        String rootAk = normalizedParent.isEmpty() ? akCode : normalizedParent;
        return QuotaRouteDecision.builder()
                .akCode(akCode)
                .parentAkCode(normalizedParent)
                .rootAkCode(rootAk)
                .shard(testShard)
                .hashTag(testHashTag)
                .mode(mode)
                .build();
    }

    private static String resolveSetting(String sysProp, String envKey, String defaultValue) {
        String propVal = System.getProperty(sysProp);
        if(StringUtils.isNotBlank(propVal)) {
            return propVal.trim();
        }
        String envVal = System.getenv(envKey);
        if(StringUtils.isNotBlank(envVal)) {
            return envVal.trim();
        }
        return defaultValue;
    }

    private static String resolvePassword() {
        String propVal = System.getProperty("bella.redis.password");
        if(propVal != null) {
            return propVal;
        }
        String envVal = System.getenv("BELLA_REDIS_PASSWORD");
        if(envVal != null) {
            return envVal;
        }
        return "123456";
    }
}
