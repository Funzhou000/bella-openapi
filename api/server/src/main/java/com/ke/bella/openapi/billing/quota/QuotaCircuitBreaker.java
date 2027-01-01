package com.ke.bella.openapi.billing.quota;

import java.time.Clock;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import lombok.extern.slf4j.Slf4j;

/**
 * Redis 配额账本故障熔断器（RFC-001 V1.1 §7.2）。
 * <p>
 * 三态流转：{@code CLOSED} ↔ {@code OPEN} ↔ {@code HALF_OPEN}。
 * <ul>
 *     <li>严禁将业务拒单（{@code REJECT_CHILD_QUOTA} / {@code REJECT_PARENT_QUOTA}，429）计入失败；</li>
 *     <li>单次 Redis 调用耗时超过 {@code timeoutMs}（默认 200ms）即视为基础设施慢调用失败；</li>
 *     <li>通过单调递增 {@code cycleGen} 代际版本号与 {@code halfOpenStartedAtMs} 兜底，
 *         彻底隔离滞留旧探针污染并防止探针名额永久卡死。</li>
 * </ul>
 */
@Slf4j
@Component
public class QuotaCircuitBreaker {

    public enum State {
        CLOSED,
        OPEN,
        HALF_OPEN
    }

    public static final class Permit {
        public enum Type {
            BYPASSED_DISABLED,
            CLOSED_NORMAL,
            HALF_OPEN_PROBE,
            REJECTED_OPEN
        }

        public static final Permit BYPASSED = new Permit(Type.BYPASSED_DISABLED, 0L);
        public static final Permit NORMAL = new Permit(Type.CLOSED_NORMAL, 0L);
        public static final Permit REJECTED = new Permit(Type.REJECTED_OPEN, 0L);

        private final Type type;
        private final long cycleGen;

        private Permit(Type type, long cycleGen) {
            this.type = type;
            this.cycleGen = cycleGen;
        }

        public static Permit probe(long cycleGen) {
            return new Permit(Type.HALF_OPEN_PROBE, cycleGen);
        }

        public Type getType() {
            return type;
        }

        public long getCycleGen() {
            return cycleGen;
        }

        public boolean isAllowed() {
            return type != Type.REJECTED_OPEN;
        }

        public boolean isProbe() {
            return type == Type.HALF_OPEN_PROBE;
        }

        public boolean isTracked() {
            return type == Type.CLOSED_NORMAL || type == Type.HALF_OPEN_PROBE;
        }
    }

    static final class WindowBucket {
        long epochSecond = Long.MIN_VALUE;
        int total;
        int failures;
    }

    private final Object lock = new Object();
    private final QuotaBillingProperties properties;
    private final Clock clock;

    private volatile State state = State.CLOSED;
    private WindowBucket[] buckets;
    private int consecutiveFailures = 0;
    private long openedAtMs = 0L;
    private long halfOpenStartedAtMs = 0L;
    private long cycleGen = 0L;
    private int halfOpenIssued = 0;
    private int halfOpenSuccesses = 0;

    @Autowired
    public QuotaCircuitBreaker(QuotaBillingProperties properties) {
        this(properties, Clock.systemUTC());
    }

    public QuotaCircuitBreaker(QuotaBillingProperties properties, Clock clock) {
        if(properties == null) {
            throw new IllegalArgumentException("properties must not be null");
        }
        if(clock == null) {
            throw new IllegalArgumentException("clock must not be null");
        }
        this.properties = properties;
        this.clock = clock;
        this.buckets = createBuckets(properties.getCircuitBreaker().getEffectiveWindowSeconds());
    }

    /**
     * 尝试申请一次访问 Redis 配额账本的许可令牌。
     * <p>
     * 实现契约：
     * <ol>
     *     <li>若 {@code !isEnabled()}，直接返回 {@link Permit#BYPASSED}；</li>
     *     <li>在 {@code synchronized (lock)} 内读取 {@code long nowMs = clock.millis()} 与配置
     *         {@code cooldownMs = openCooldownSeconds * 1000L}、{@code probeCount = halfOpenProbeCount}；</li>
     *     <li>若当前为 {@link State#CLOSED}：返回 {@link Permit#NORMAL}；</li>
     *     <li>若当前为 {@link State#OPEN}：
     *         <ul>
     *             <li>若 {@code nowMs - openedAtMs < cooldownMs}：返回 {@link Permit#REJECTED}；</li>
     *             <li>否则切入 {@link State#HALF_OPEN}：置 {@code state = State.HALF_OPEN}、
     *                 {@code cycleGen++}、{@code halfOpenStartedAtMs = nowMs}、
     *                 {@code halfOpenIssued = 1}、{@code halfOpenSuccesses = 0}，打 INFO 日志，
     *                 并返回 {@code Permit.probe(cycleGen)}；</li>
     *         </ul>
     *     </li>
     *     <li>若当前为 {@link State#HALF_OPEN}：
     *         <ul>
     *             <li><b>防探针名额永久卡死兜底</b>：若 {@code nowMs - halfOpenStartedAtMs >= cooldownMs}，
     *                 调用 {@link #tripToOpenLocked(long, String)}（如原因 {@code "half-open probe timeout"}）
     *                 并返回 {@link Permit#REJECTED}；</li>
     *             <li>若 {@code halfOpenIssued < probeCount}：{@code halfOpenIssued++} 并返回 {@code Permit.probe(cycleGen)}；</li>
     *             <li>否则返回 {@link Permit#REJECTED}（其余并发请求 0ms 快速降级）。</li>
     *         </ul>
     *     </li>
     * </ol>
     */
    public Permit tryAcquire() {
        if(!isEnabled()) {
            return Permit.BYPASSED;
        }
        synchronized (lock) {
            if(state == State.CLOSED) {
                return Permit.NORMAL;
            }
            long nowMs = clock.millis();
            long cooldownMs = properties.getCircuitBreaker().getEffectiveOpenCooldownSeconds() * 1000L;
            int probeCount = properties.getCircuitBreaker().getEffectiveHalfOpenProbeCount();
            if(state == State.OPEN) {
                if(nowMs - openedAtMs < cooldownMs) {
                    return Permit.REJECTED;
                }
                state = State.HALF_OPEN;
                cycleGen++;
                halfOpenStartedAtMs = nowMs;
                halfOpenIssued = 1;
                halfOpenSuccesses = 0;
                log.info("[QUOTA-CB] Circuit breaker entered HALF_OPEN: cluster={}, cycleGen={}, probeCount={}",
                        getClusterName(), cycleGen, probeCount);
                return Permit.probe(cycleGen);
            }
            if(state == State.HALF_OPEN) {
                if(nowMs - halfOpenStartedAtMs >= cooldownMs) {
                    tripToOpenLocked(nowMs, "half-open probe timeout");
                    return Permit.REJECTED;
                }
                if(halfOpenIssued < probeCount) {
                    halfOpenIssued++;
                    return Permit.probe(cycleGen);
                }
                return Permit.REJECTED;
            }
            return Permit.REJECTED;
        }
    }

    /**
     * 记录一次业务响应成功（含正常 {@code OK} 以及业务额度不足 {@code 429}）。
     * <p>
     * 实现契约：
     * <ol>
     *     <li>若 {@code permit == null || !permit.isTracked() || !isEnabled()}，直接返回；</li>
     *     <li><b>慢调用超时判定</b>：若 {@code elapsedMs > properties.getCircuitBreaker().getEffectiveTimeoutMs()}，
     *         直接转调 {@link #recordInfraFailure(Permit)} 并返回；</li>
     *     <li>在 {@code synchronized (lock)} 内：
     *         <ul>
     *             <li>若 {@code permit.isProbe()}：校验 {@code state == State.HALF_OPEN && permit.getCycleGen() == this.cycleGen}
     *                 （不匹配说明是过期滞留探针，静默忽略）；{@code halfOpenSuccesses++}；
     *                 若 {@code halfOpenSuccesses >= properties.getCircuitBreaker().getEffectiveHalfOpenProbeCount()}，
     *                 调用 {@link #closeLocked()} 切回 {@link State#CLOSED}；</li>
     *             <li>否则（{@code CLOSED_NORMAL}）：若 {@code state != State.CLOSED} 直接返回；
     *                 清零 {@code consecutiveFailures = 0}；调用 {@link #recordIntoWindowLocked(long, boolean)}
     *                 传入 {@code (clock.millis(), false)}。</li>
     *         </ul>
     *     </li>
     * </ol>
     */
    public void recordSuccess(Permit permit, long elapsedMs) {
        if(permit == null || !permit.isTracked() || !isEnabled()) {
            return;
        }
        if(elapsedMs > properties.getCircuitBreaker().getEffectiveTimeoutMs()) {
            recordInfraFailure(permit);
            return;
        }
        synchronized (lock) {
            if(permit.isProbe()) {
                if(state != State.HALF_OPEN || permit.getCycleGen() != this.cycleGen) {
                    return;
                }
                halfOpenSuccesses++;
                if(halfOpenSuccesses >= properties.getCircuitBreaker().getEffectiveHalfOpenProbeCount()) {
                    closeLocked();
                }
            } else {
                if(state != State.CLOSED) {
                    return;
                }
                consecutiveFailures = 0;
                recordIntoWindowLocked(clock.millis(), false);
            }
        }
    }

    /**
     * 记录一次基础设施异常（Redis 连接超时、宕机、Lua 执行异常或慢调用超阈值）。
     * <p>
     * 实现契约：
     * <ol>
     *     <li>若 {@code permit == null || !permit.isTracked() || !isEnabled()}，直接返回；</li>
     *     <li>在 {@code synchronized (lock)} 内读取 {@code long nowMs = clock.millis()}：
     *         <ul>
     *             <li>若 {@code permit.isProbe()}：校验 {@code state == State.HALF_OPEN && permit.getCycleGen() == this.cycleGen}
     *                 （不匹配说明是过期滞留探针，静默忽略）；立刻调用 {@link #tripToOpenLocked(long, String)}
     *                 （如原因 {@code "half-open probe failed"}）打回 {@link State#OPEN} 重新开始冷却；</li>
     *             <li>否则（{@code CLOSED_NORMAL}）：若 {@code state != State.CLOSED} 直接返回；
     *                 {@code consecutiveFailures++}；调用 {@link #recordIntoWindowLocked(long, boolean)} 传入 {@code (nowMs, true)}；
     *                 若 {@code consecutiveFailures >= consecutiveFailureThreshold} 或
     *                 {@link #isErrorRateExceededLocked(long)} 为真，调用 {@link #tripToOpenLocked(long, String)}。</li>
     *         </ul>
     *     </li>
     * </ol>
     */
    public void recordInfraFailure(Permit permit) {
        if(permit == null || !permit.isTracked() || !isEnabled()) {
            return;
        }
        synchronized (lock) {
            long nowMs = clock.millis();
            if(permit.isProbe()) {
                if(state != State.HALF_OPEN || permit.getCycleGen() != this.cycleGen) {
                    return;
                }
                tripToOpenLocked(nowMs, "half-open probe failed");
                return;
            }
            if(state != State.CLOSED) {
                return;
            }
            consecutiveFailures++;
            recordIntoWindowLocked(nowMs, true);
            int consecutiveThreshold = properties.getCircuitBreaker().getEffectiveConsecutiveFailureThreshold();
            if(consecutiveFailures >= consecutiveThreshold) {
                tripToOpenLocked(nowMs, "consecutive failures=" + consecutiveFailures);
            } else if(isErrorRateExceededLocked(nowMs)) {
                tripToOpenLocked(nowMs, "sliding window error rate exceeded");
            }
        }
    }

    public boolean isEnabled() {
        return properties.getCircuitBreaker().isEnabled();
    }

    public State getState() {
        return state;
    }

    public boolean isDegraded() {
        return state != State.CLOSED;
    }

    public String getClusterName() {
        return properties.getCircuitBreaker().getEffectiveClusterName();
    }

    public long getCycleGen() {
        synchronized (lock) {
            return cycleGen;
        }
    }

    public int getConsecutiveFailures() {
        synchronized (lock) {
            return consecutiveFailures;
        }
    }

    public int getHalfOpenIssued() {
        synchronized (lock) {
            return halfOpenIssued;
        }
    }

    public int getHalfOpenSuccesses() {
        synchronized (lock) {
            return halfOpenSuccesses;
        }
    }

    public void reset() {
        synchronized (lock) {
            state = State.CLOSED;
            clearWindowLocked();
            consecutiveFailures = 0;
            openedAtMs = 0L;
            halfOpenStartedAtMs = 0L;
            halfOpenIssued = 0;
            halfOpenSuccesses = 0;
            cycleGen++;
        }
    }

    protected void tripToOpenLocked(long nowMs, String reason) {
        state = State.OPEN;
        openedAtMs = nowMs;
        halfOpenStartedAtMs = 0L;
        halfOpenIssued = 0;
        halfOpenSuccesses = 0;
        cycleGen++;
        log.warn("[QUOTA-CB] Circuit breaker tripped to OPEN: cluster={}, cycleGen={}, reason={}",
                getClusterName(), cycleGen, reason);
    }

    protected void closeLocked() {
        state = State.CLOSED;
        consecutiveFailures = 0;
        openedAtMs = 0L;
        halfOpenStartedAtMs = 0L;
        halfOpenIssued = 0;
        halfOpenSuccesses = 0;
        cycleGen++;
        clearWindowLocked();
        log.info("[QUOTA-CB] Circuit breaker recovered to CLOSED: cluster={}, cycleGen={}",
                getClusterName(), cycleGen);
    }

    protected void recordIntoWindowLocked(long nowMs, boolean infraFailure) {
        int windowSeconds = properties.getCircuitBreaker().getEffectiveWindowSeconds();
        if(buckets.length != windowSeconds) {
            buckets = createBuckets(windowSeconds);
        }
        long epochSecond = Math.floorDiv(nowMs, 1000L);
        int idx = (int) Math.floorMod(epochSecond, (long) windowSeconds);
        WindowBucket bucket = buckets[idx];
        if(bucket.epochSecond != epochSecond) {
            bucket.epochSecond = epochSecond;
            bucket.total = 0;
            bucket.failures = 0;
        }
        bucket.total++;
        if(infraFailure) {
            bucket.failures++;
        }
    }

    protected boolean isErrorRateExceededLocked(long nowMs) {
        QuotaBillingProperties.CircuitBreakerProperties cb = properties.getCircuitBreaker();
        int windowSeconds = cb.getEffectiveWindowSeconds();
        if(buckets.length != windowSeconds) {
            return false;
        }
        long nowSec = Math.floorDiv(nowMs, 1000L);
        int total = 0;
        int failures = 0;
        for (WindowBucket bucket : buckets) {
            if(bucket.epochSecond != Long.MIN_VALUE
                    && bucket.epochSecond <= nowSec
                    && (nowSec - bucket.epochSecond) < windowSeconds) {
                total += bucket.total;
                failures += bucket.failures;
            }
        }
        return total >= cb.getEffectiveMinSamples()
                && ((double) failures / (double) total) > cb.getEffectiveErrorRateThreshold();
    }

    protected void clearWindowLocked() {
        int windowSeconds = properties.getCircuitBreaker().getEffectiveWindowSeconds();
        if(buckets.length != windowSeconds) {
            buckets = createBuckets(windowSeconds);
            return;
        }
        for (WindowBucket bucket : buckets) {
            bucket.epochSecond = Long.MIN_VALUE;
            bucket.total = 0;
            bucket.failures = 0;
        }
    }

    private static WindowBucket[] createBuckets(int windowSeconds) {
        WindowBucket[] arr = new WindowBucket[windowSeconds];
        for (int i = 0; i < windowSeconds; i++) {
            arr[i] = new WindowBucket();
        }
        return arr;
    }
}
