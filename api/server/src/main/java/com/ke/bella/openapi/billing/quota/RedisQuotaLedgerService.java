package com.ke.bella.openapi.billing.quota;

import com.ke.bella.openapi.script.LuaScriptExecutor;
import com.ke.bella.openapi.script.ScriptType;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.redisson.api.RLock;
import org.redisson.api.RMap;
import org.redisson.api.RedissonClient;
import org.redisson.client.RedisException;
import org.redisson.client.codec.StringCodec;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * 基于 Redis Lua 的配额账本原子状态机服务。
 * <p>
 * 核心保证：
 * <ul>
 *     <li>同槽 HashTag {@code {q:N}} 且无父 AK 时绝不传空 Key 占位，消除 Redis Cluster {@code CROSSSLOT}；</li>
 *     <li>冷启动 {@code NEED_INIT} 走 {@code RLock + Double-Check + init_balance.lua (HSETNX)} 逐 AK 初始化，防击穿与倒挂；</li>
 *     <li>统一使用 {@link StringCodec#INSTANCE} 与有界重试，隔离基础设施异常为 {@link QuotaLedgerException}。</li>
 * </ul>
 */
@Slf4j
@Component
public class RedisQuotaLedgerService {

    public static final long BALANCE_TTL_SECONDS = 40L * 24 * 3600;
    public static final long REQUEST_TTL_SECONDS = 2L * 3600;
    public static final long INIT_LOCK_WAIT_MS = 3_000L;
    public static final long INIT_LOCK_LEASE_MS = 5_000L;
    public static final int MAX_INIT_RETRIES = 2;

    static final String SCRIPT_INIT_BALANCE = "/init_balance";
    static final String SCRIPT_FREEZE = "/freeze";
    static final String SCRIPT_COMMIT = "/commit";
    static final String SCRIPT_CANCEL = "/cancel";
    static final String SCRIPT_DIRECT_COMMIT = "/direct_commit";
    static final String SCRIPT_ADJUST_USED = "/adjust_used";

    private static final String FIELD_USED = "used";
    private static final String FIELD_FROZEN = "frozen";
    private static final int MAX_STREAM_META_LEN = 64;

    private final RedissonClient redissonClient;
    private final LuaScriptExecutor luaScriptExecutor;
    private final QuotaDbCostLoader dbCostLoader;
    private final QuotaMetricsRecorder metricsRecorder;

    public RedisQuotaLedgerService(RedissonClient redissonClient,
            LuaScriptExecutor luaScriptExecutor,
            QuotaDbCostLoader dbCostLoader) {
        this(redissonClient, luaScriptExecutor, dbCostLoader, null);
    }

    @Autowired
    public RedisQuotaLedgerService(RedissonClient redissonClient,
            LuaScriptExecutor luaScriptExecutor,
            QuotaDbCostLoader dbCostLoader,
            @Autowired(required = false) QuotaMetricsRecorder metricsRecorder) {
        if(redissonClient == null) {
            throw new IllegalArgumentException("redissonClient must not be null");
        }
        if(luaScriptExecutor == null) {
            throw new IllegalArgumentException("luaScriptExecutor must not be null");
        }
        if(dbCostLoader == null) {
            throw new IllegalArgumentException("dbCostLoader must not be null");
        }
        this.redissonClient = redissonClient;
        this.luaScriptExecutor = luaScriptExecutor;
        this.dbCostLoader = dbCostLoader;
        this.metricsRecorder = metricsRecorder;
    }

    public QuotaFreezeResult freeze(QuotaFreezeRequest request) {
        if(request == null || request.getRoute() == null) {
            throw new IllegalArgumentException("freeze request and route must not be null");
        }
        if(request.getFrozenMicroCents() < 0
                || request.getChildQuotaMicroCents() < 0
                || request.getParentQuotaMicroCents() < 0) {
            throw new IllegalArgumentException("freeze amounts and quotas must be non-negative");
        }
        if(request.getExpireAtMs() <= 0) {
            throw new IllegalArgumentException("expireAtMs must be positive, got: " + request.getExpireAtMs());
        }

        QuotaRouteDecision route = request.getRoute();
        String month = request.getMonth();
        String childBalKey = QuotaRedisKeys.childBalanceKey(route, month);
        String parentBalKey = QuotaRedisKeys.parentBalanceKey(route, month);
        String reqKey = QuotaRedisKeys.requestKey(route, month, request.getRequestId());
        String zsetKey = QuotaRedisKeys.freezeZSetKey(route);
        String zsetMember = QuotaRedisKeys.zsetMember(route, request.getRequestId(), month);

        List<Object> keys = buildKeys(parentBalKey, childBalKey, reqKey, zsetKey);
        List<Object> args = Arrays.asList(
                route.getAkCode(),
                route.getParentAkCode(),
                request.getFrozenMicroCents(),
                request.getChildQuotaMicroCents(),
                request.getParentQuotaMicroCents(),
                request.getExpireAtMs(),
                zsetMember,
                REQUEST_TTL_SECONDS);

        List<Object> reply = executeWithInitRetry(route, month, () -> executeScript(SCRIPT_FREEZE, keys, args), true);
        String code = asString(reply.get(0));
        switch (code) {
            case "OK":
                return QuotaFreezeResult.builder()
                        .status(QuotaFreezeResult.Status.OK)
                        .frozenMicroCents(reply.size() > 1 ? asLong(reply.get(1)) : request.getFrozenMicroCents())
                        .build();
            case "ALREADY_EXISTS":
                return QuotaFreezeResult.builder()
                        .status(QuotaFreezeResult.Status.ALREADY_EXISTS)
                        .existingStatus(reply.size() > 1 ? asString(reply.get(1)) : "")
                        .build();
            case "REJECT_CHILD_QUOTA":
                return QuotaFreezeResult.builder()
                        .status(QuotaFreezeResult.Status.REJECT_CHILD_QUOTA)
                        .currentUsedMicroCents(reply.size() > 1 ? asLong(reply.get(1)) : 0L)
                        .currentFrozenMicroCents(reply.size() > 2 ? asLong(reply.get(2)) : 0L)
                        .build();
            case "REJECT_PARENT_QUOTA":
                return QuotaFreezeResult.builder()
                        .status(QuotaFreezeResult.Status.REJECT_PARENT_QUOTA)
                        .currentUsedMicroCents(reply.size() > 1 ? asLong(reply.get(1)) : 0L)
                        .currentFrozenMicroCents(reply.size() > 2 ? asLong(reply.get(2)) : 0L)
                        .build();
            default:
                throw new QuotaLedgerException("Unexpected freeze.lua reply: " + reply);
        }
    }

    public QuotaCommitResult commit(QuotaCommitRequest request) {
        if(request == null || request.getRoute() == null) {
            throw new IllegalArgumentException("commit request and route must not be null");
        }
        if(request.getActualMicroCents() < 0) {
            throw new IllegalArgumentException("actualMicroCents must be non-negative, got: " + request.getActualMicroCents());
        }
        if(StringUtils.isBlank(request.getBillingSource())) {
            throw new IllegalArgumentException("billingSource must not be blank");
        }

        QuotaRouteDecision route = request.getRoute();
        String month = request.getMonth();
        String childBalKey = QuotaRedisKeys.childBalanceKey(route, month);
        String parentBalKey = QuotaRedisKeys.parentBalanceKey(route, month);
        String reqKey = QuotaRedisKeys.requestKey(route, month, request.getRequestId());
        String zsetKey = QuotaRedisKeys.freezeZSetKey(route);
        String streamKey = QuotaRedisKeys.commitStreamKey(route);
        String zsetMember = QuotaRedisKeys.zsetMember(route, request.getRequestId(), month);

        List<Object> keys = buildKeys(parentBalKey, childBalKey, reqKey, zsetKey, streamKey);
        List<Object> args = Arrays.asList(
                request.getRequestId(),
                route.getAkCode(),
                route.getParentAkCode(),
                month,
                request.getActualMicroCents(),
                zsetMember,
                request.getBillingSource(),
                route.isShadow() ? "1" : "0",
                REQUEST_TTL_SECONDS,
                normalizeStreamMeta(request.getEndpoint()),
                normalizeStreamMeta(request.getModel()),
                normalizeStreamMeta(request.getChannelCode()));

        List<Object> reply = executeWithInitRetry(route, month, () -> executeScript(SCRIPT_COMMIT, keys, args));
        String code = asString(reply.get(0));
        switch (code) {
            case "OK":
                String subStatus = reply.size() > 1 ? asString(reply.get(1)) : "";
                if("IDEMPOTENT".equals(subStatus)) {
                    return QuotaCommitResult.builder()
                            .status(QuotaCommitResult.Status.IDEMPOTENT_OK)
                            .actualMicroCents(request.getActualMicroCents())
                            .build();
                }
                if("NORMAL".equals(subStatus)) {
                    return QuotaCommitResult.builder()
                            .status(QuotaCommitResult.Status.OK)
                            .frozenMicroCents(reply.size() > 2 ? asLong(reply.get(2)) : 0L)
                            .actualMicroCents(reply.size() > 3 ? asLong(reply.get(3)) : request.getActualMicroCents())
                            .build();
                }
                throw new QuotaLedgerException("Unexpected commit.lua OK sub-status: " + reply);
            case "LATE_COMMITTED":
                return QuotaCommitResult.builder()
                        .status(QuotaCommitResult.Status.LATE_COMMITTED)
                        .frozenMicroCents(reply.size() > 1 ? asLong(reply.get(1)) : 0L)
                        .actualMicroCents(reply.size() > 2 ? asLong(reply.get(2)) : request.getActualMicroCents())
                        .build();
            case "ORPHAN_COMMITTED":
                return QuotaCommitResult.builder()
                        .status(QuotaCommitResult.Status.ORPHAN_COMMITTED)
                        .frozenMicroCents(0L)
                        .actualMicroCents(reply.size() > 2 ? asLong(reply.get(2)) : request.getActualMicroCents())
                        .build();
            default:
                throw new QuotaLedgerException("Unexpected commit.lua reply: " + reply);
        }
    }

    public QuotaCancelResult cancel(QuotaCancelRequest request) {
        if(request == null || request.getRoute() == null) {
            throw new IllegalArgumentException("cancel request and route must not be null");
        }

        QuotaRouteDecision route = request.getRoute();
        String month = request.getMonth();
        String childBalKey = QuotaRedisKeys.childBalanceKey(route, month);
        String parentBalKey = QuotaRedisKeys.parentBalanceKey(route, month);
        String reqKey = QuotaRedisKeys.requestKey(route, month, request.getRequestId());
        String zsetKey = QuotaRedisKeys.freezeZSetKey(route);
        String zsetMember = QuotaRedisKeys.zsetMember(route, request.getRequestId(), month);

        List<Object> keys = buildKeys(parentBalKey, childBalKey, reqKey, zsetKey);
        List<Object> args = Arrays.asList(
                route.getParentAkCode(),
                zsetMember,
                request.isZombie() ? "1" : "0",
                request.getNowMs());

        List<Object> reply = executeScript(SCRIPT_CANCEL, keys, args);
        String code = asString(reply.get(0));
        switch (code) {
            case "OK":
                boolean transitionedFromFrozen = reply.size() > 2;
                return QuotaCancelResult.builder()
                        .status(QuotaCancelResult.Status.OK)
                        .detail(reply.size() > 1 ? asString(reply.get(1)) : "")
                        .releasedFrozenMicroCents(transitionedFromFrozen ? asLong(reply.get(2)) : 0L)
                        .transitionedFromFrozen(transitionedFromFrozen)
                        .build();
            case "NOT_EXPIRED":
                return QuotaCancelResult.builder()
                        .status(QuotaCancelResult.Status.NOT_EXPIRED)
                        .expireAtMs(reply.size() > 1 ? asLong(reply.get(1)) : 0L)
                        .build();
            default:
                throw new QuotaLedgerException("Unexpected cancel.lua reply: " + reply);
        }
    }

    public QuotaDirectCommitResult directCommit(QuotaDirectCommitRequest request) {
        if(request == null || request.getRoute() == null) {
            throw new IllegalArgumentException("directCommit request and route must not be null");
        }
        if(request.getActualMicroCents() < 0) {
            throw new IllegalArgumentException("actualMicroCents must be non-negative, got: " + request.getActualMicroCents());
        }
        if(StringUtils.isBlank(request.getBillingSource())) {
            throw new IllegalArgumentException("billingSource must not be blank");
        }

        QuotaRouteDecision route = request.getRoute();
        String month = request.getMonth();
        String childBalKey = QuotaRedisKeys.childBalanceKey(route, month);
        String parentBalKey = QuotaRedisKeys.parentBalanceKey(route, month);
        String reqKey = QuotaRedisKeys.requestKey(route, month, request.getRequestId());
        String streamKey = QuotaRedisKeys.commitStreamKey(route);

        List<Object> keys = buildKeys(parentBalKey, childBalKey, reqKey, streamKey);
        List<Object> args = Arrays.asList(
                request.getRequestId(),
                route.getAkCode(),
                route.getParentAkCode(),
                month,
                request.getActualMicroCents(),
                request.getBillingSource(),
                route.isShadow() ? "1" : "0",
                REQUEST_TTL_SECONDS,
                normalizeStreamMeta(request.getEndpoint()),
                normalizeStreamMeta(request.getModel()),
                normalizeStreamMeta(request.getChannelCode()));

        List<Object> reply = executeWithInitRetry(route, month, () -> executeScript(SCRIPT_DIRECT_COMMIT, keys, args));
        String code = asString(reply.get(0));
        if(!"OK".equals(code)) {
            throw new QuotaLedgerException("Unexpected direct_commit.lua reply: " + reply);
        }
        String subStatus = reply.size() > 1 ? asString(reply.get(1)) : "";
        if("IDEMPOTENT".equals(subStatus)) {
            return QuotaDirectCommitResult.builder()
                    .status(QuotaDirectCommitResult.Status.IDEMPOTENT_OK)
                    .actualMicroCents(request.getActualMicroCents())
                    .build();
        }
        if("DIRECT_NO_FREEZE".equals(subStatus)) {
            return QuotaDirectCommitResult.builder()
                    .status(QuotaDirectCommitResult.Status.OK)
                    .actualMicroCents(reply.size() > 2 ? asLong(reply.get(2)) : request.getActualMicroCents())
                    .build();
        }
        throw new QuotaLedgerException("Unexpected direct_commit.lua OK sub-status: " + reply);
    }

    /**
     * 读取指定 AK 的实时月账本快照（缺失时先触发冷启动回源）。
     * 显式使用 {@link StringCodec#INSTANCE} 读取 Hash，兼容 Redisson 3.17.7 默认编解码器差异。
     */
    public QuotaBalanceSnapshot readBalance(QuotaRouteDecision route, String targetAkCode, String month) {
        if(route == null) {
            throw new IllegalArgumentException("route must not be null");
        }
        String balKey = QuotaRedisKeys.balanceKey(route.getHashTag(), month, targetAkCode, route.isShadow());
        if(!balanceExists(balKey)) {
            ensureBalanceInitialized(route.getHashTag(), month, targetAkCode, route.isShadow());
        }
        RMap<String, String> balMap = redissonClient.getMap(balKey, StringCodec.INSTANCE);
        Map<String, String> values = balMap.getAll(new HashSet<>(Arrays.asList(FIELD_USED, FIELD_FROZEN)));
        long used = parseLongOrZero(values.get(FIELD_USED));
        long frozen = parseLongOrZero(values.get(FIELD_FROZEN));
        return QuotaBalanceSnapshot.builder()
                .akCode(targetAkCode)
                .month(month)
                .usedMicroCents(used)
                .frozenMicroCents(frozen)
                .build();
    }

    /**
     * 只读检查指定 AK 账本快照；Key 不存在时返回 {@code null}，绝不触发冷启动回源。
     * 供在线对账扫描使用（1-RTT {@code HMGET used frozen}）。
     */
    public QuotaBalanceSnapshot readBalanceIfPresent(String hashTag, String month, String targetAkCode, boolean shadow) {
        String balKey = QuotaRedisKeys.balanceKey(hashTag, month, targetAkCode, shadow);
        Map<String, String> values;
        try {
            RMap<String, String> balMap = redissonClient.getMap(balKey, StringCodec.INSTANCE);
            values = balMap.getAll(new HashSet<>(Arrays.asList(FIELD_USED, FIELD_FROZEN)));
        } catch (RedisException e) {
            throw new QuotaLedgerException("Failed to read balance hash: " + balKey, e);
        }
        if(values == null || (!values.containsKey(FIELD_USED) && !values.containsKey(FIELD_FROZEN))) {
            return null;
        }
        long used = parseLongOrZero(values.get(FIELD_USED));
        long frozen = parseLongOrZero(values.get(FIELD_FROZEN));
        return QuotaBalanceSnapshot.builder()
                .akCode(targetAkCode.trim())
                .month(month.trim())
                .usedMicroCents(used)
                .frozenMicroCents(frozen)
                .build();
    }

    /**
     * 仅在账本 Key 已存在时通过 {@code adjust_used.lua} 按 {@code HINCRBY delta} 原子增量修正 {@code used}。
     * 绝不隐式建 0 脏 Key，绝不使用 {@code HSET} 绝对值覆写。
     */
    public QuotaAdjustResult adjustUsedIfPresent(String hashTag, String month, String targetAkCode,
            boolean shadow, long deltaMicroCents) {
        if(deltaMicroCents < -QuotaAmountConverter.MAX_LUA_SAFE_MICRO_CENTS
                || deltaMicroCents > QuotaAmountConverter.MAX_LUA_SAFE_MICRO_CENTS) {
            throw new IllegalArgumentException(
                    "deltaMicroCents must be in [" + (-QuotaAmountConverter.MAX_LUA_SAFE_MICRO_CENTS)
                            + ", " + QuotaAmountConverter.MAX_LUA_SAFE_MICRO_CENTS + "], got: " + deltaMicroCents);
        }
        String balKey = QuotaRedisKeys.balanceKey(hashTag, month, targetAkCode, shadow);
        List<Object> reply = executeScript(
                SCRIPT_ADJUST_USED,
                Collections.singletonList(balKey),
                Collections.singletonList(deltaMicroCents));
        String code = asString(reply.get(0));
        switch (code) {
            case "MISSING":
                return QuotaAdjustResult.builder()
                        .status(QuotaAdjustResult.Status.MISSING)
                        .appliedDeltaMicroCents(0L)
                        .newUsedMicroCents(0L)
                        .build();
            case "NOOP":
                return QuotaAdjustResult.builder()
                        .status(QuotaAdjustResult.Status.NOOP)
                        .appliedDeltaMicroCents(0L)
                        .newUsedMicroCents(reply.size() > 1 ? asLong(reply.get(1)) : 0L)
                        .build();
            case "ADJUSTED":
                return QuotaAdjustResult.builder()
                        .status(QuotaAdjustResult.Status.ADJUSTED)
                        .appliedDeltaMicroCents(reply.size() > 1 ? asLong(reply.get(1)) : deltaMicroCents)
                        .newUsedMicroCents(reply.size() > 2 ? asLong(reply.get(2)) : 0L)
                        .build();
            default:
                throw new QuotaLedgerException("Unexpected adjust_used.lua reply: " + reply);
        }
    }

    /**
     * 带冷启动回源的有界重试执行器（最多执行 {@code MAX_INIT_RETRIES + 1} 次，超限 Fail-Fast）。
     * 子/父账本均缺失时逐个串行初始化，避免嵌套持锁引发死锁或扩大锁粒度。
     */
    List<Object> executeWithInitRetry(QuotaRouteDecision route, String month, Supplier<List<Object>> scriptInvoker) {
        return executeWithInitRetry(route, month, scriptInvoker, false);
    }

    List<Object> executeWithInitRetry(QuotaRouteDecision route, String month, Supplier<List<Object>> scriptInvoker,
            boolean recordNeedInitMetric) {
        for (int attempt = 0; attempt <= MAX_INIT_RETRIES; attempt++) {
            List<Object> reply = scriptInvoker.get();
            String code = asString(reply.get(0));
            if(!"NEED_INIT".equals(code)) {
                return reply;
            }
            if(recordNeedInitMetric && metricsRecorder != null) {
                metricsRecorder.recordFreezeResult(QuotaMetricsRecorder.RESULT_NEED_INIT);
            }
            if(attempt == MAX_INIT_RETRIES) {
                throw new QuotaLedgerException("Quota balance still NEED_INIT after " + MAX_INIT_RETRIES
                        + " retries, akCode=" + route.getAkCode() + ", month=" + month);
            }
            boolean missingChild = reply.size() > 1 && asLong(reply.get(1)) == 1L;
            boolean missingParent = reply.size() > 2 && asLong(reply.get(2)) == 1L;
            if(!missingChild && (!missingParent || !route.hasParent())) {
                throw new QuotaLedgerException("Unexpected NEED_INIT reply without actionable missing balance: " + reply);
            }
            if(missingChild) {
                ensureBalanceInitialized(route.getHashTag(), month, route.getAkCode(), route.isShadow());
            }
            if(missingParent && route.hasParent()) {
                ensureBalanceInitialized(route.getHashTag(), month, route.getParentAkCode(), route.isShadow());
            }
        }
        throw new QuotaLedgerException("Unreachable: init retry loop exited unexpectedly");
    }

    /**
     * 单 AK 账本冷启动安全回源初始化（RLock + Double-Check + {@code init_balance.lua}）。
     * 防止缓存缺失并发回源击穿 MySQL，并配合 Lua {@code HSETNX} 消除锁超时场景下的缓存倒挂。
     */
    void ensureBalanceInitialized(String hashTag, String month, String akCode, boolean shadow) {
        String balKey = QuotaRedisKeys.balanceKey(hashTag, month, akCode, shadow);
        if(balanceExists(balKey)) {
            return;
        }
        String lockKey = QuotaRedisKeys.initLockKey(akCode, month, shadow);
        RLock lock = redissonClient.getLock(lockKey);
        boolean locked = false;
        try {
            locked = lock.tryLock(INIT_LOCK_WAIT_MS, INIT_LOCK_LEASE_MS, TimeUnit.MILLISECONDS);
            if(!locked) {
                if(balanceExists(balKey)) {
                    return;
                }
                throw new QuotaLedgerException("Failed to acquire init lock for " + balKey);
            }
            if(balanceExists(balKey)) {
                return;
            }
            BigDecimal dbUsedCents = dbCostLoader.loadMonthCostInCents(akCode, month);
            BigDecimal safeCents = dbUsedCents != null ? dbUsedCents : BigDecimal.ZERO;
            long dbUsedMicroCents = QuotaAmountConverter.centsToMicroCentsForSettlement(safeCents);
            executeInitBalanceScript(balKey, dbUsedMicroCents);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new QuotaLedgerException("Interrupted while waiting for init lock for " + balKey, e);
        } catch (RedisException e) {
            throw new QuotaLedgerException("Failed to acquire init lock for " + balKey, e);
        } finally {
            if(locked) {
                try {
                    if(lock.isHeldByCurrentThread()) {
                        lock.unlock();
                    }
                } catch (IllegalMonitorStateException | RedisException e) {
                    log.warn("Failed to release init lock for {}", balKey, e);
                }
            }
        }
    }

    protected boolean balanceExists(String balKey) {
        try {
            return redissonClient.getKeys().countExists(balKey) > 0;
        } catch (RedisException e) {
            throw new QuotaLedgerException("Failed to check balance key existence: " + balKey, e);
        }
    }

    protected void executeInitBalanceScript(String balKey, long dbUsedMicroCents) {
        List<Object> keys = Collections.singletonList(balKey);
        List<Object> args = Arrays.asList(dbUsedMicroCents, BALANCE_TTL_SECONDS);
        List<Object> reply = executeScript(SCRIPT_INIT_BALANCE, keys, args);
        String code = asString(reply.get(0));
        if(!"INITIALIZED".equals(code) && !"ALREADY_EXISTS".equals(code)) {
            throw new QuotaLedgerException("Unexpected init_balance.lua reply: " + reply);
        }
    }

    protected List<Object> executeScript(String scriptFile, List<Object> keys, List<Object> args) {
        try {
            List<Object> reply = luaScriptExecutor.executeMulti(scriptFile, ScriptType.quota, keys, args);
            if(reply == null || reply.isEmpty()) {
                throw new QuotaLedgerException("Empty Lua reply for script: " + scriptFile);
            }
            return reply;
        } catch (IOException | RedisException e) {
            throw new QuotaLedgerException("Failed to execute quota Lua script: " + scriptFile, e);
        }
    }

    private List<Object> buildKeys(String optionalParentBalKey, String... requiredKeys) {
        List<Object> keys = new ArrayList<>(requiredKeys.length + (optionalParentBalKey != null ? 1 : 0));
        Collections.addAll(keys, requiredKeys);
        // 无父 AK 时绝不传空串占位，保证 KEYS[] 100% 落在同一 {q:N} HashSlot
        if(optionalParentBalKey != null) {
            keys.add(optionalParentBalKey);
        }
        return keys;
    }

    protected String asString(Object value) {
        return value == null ? "" : String.valueOf(value);
    }

    protected long asLong(Object value) {
        if(value instanceof Number) {
            return ((Number) value).longValue();
        }
        if(value == null) {
            throw new QuotaLedgerException("Expected numeric Lua reply element, got null");
        }
        try {
            return Long.parseLong(String.valueOf(value));
        } catch (NumberFormatException e) {
            throw new QuotaLedgerException("Expected numeric Lua reply element, got: " + value, e);
        }
    }

    private String normalizeStreamMeta(String value) {
        if(StringUtils.isBlank(value)) {
            return "";
        }
        String trimmed = value.trim();
        return trimmed.length() <= MAX_STREAM_META_LEN ? trimmed : trimmed.substring(0, MAX_STREAM_META_LEN);
    }

    private long parseLongOrZero(String raw) {
        if(StringUtils.isBlank(raw)) {
            return 0L;
        }
        try {
            return Long.parseLong(raw.trim());
        } catch (NumberFormatException e) {
            throw new QuotaLedgerException("Invalid numeric value in Redis balance hash: " + raw, e);
        }
    }
}
