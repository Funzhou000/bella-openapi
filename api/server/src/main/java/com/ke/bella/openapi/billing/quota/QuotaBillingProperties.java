package com.ke.bella.openapi.billing.quota;

import lombok.Data;
import org.apache.commons.lang3.StringUtils;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 配额防超扣与计费一致性 V1 动态配置。
 */
@Data
@Component
@ConfigurationProperties(prefix = "bella.quota.billing")
public class QuotaBillingProperties {

    private static final int FALLBACK_DEFAULT_MAX_OUTPUT_TOKENS = 4096;
    private static final long DEFAULT_NON_STREAM_FREEZE_EXPIRE_MS = 5L * 60 * 1000;
    private static final long DEFAULT_STREAM_FREEZE_EXPIRE_MS = 35L * 60 * 1000;

    /**
     * 全局模式总开关。设为 OFF 时拥有最高回滚优先级，覆盖白名单与灰度百分比。
     */
    private QuotaMode mode = QuotaMode.OFF;

    /**
     * Redis Cluster HashTag 固定分桶数量（{q:0} ~ {q:shardCount-1}）。
     */
    private int shardCount = 64;

    /**
     * 按 rootAkCode 稳定哈希放量的百分比（0..100）。
     */
    private int grayPercent = 0;

    /**
     * 强制走 ENFORCE 的 rootAkCode 白名单（全局 mode != OFF 时生效）。
     */
    private Set<String> enforceWhitelist = new HashSet<>();

    /**
     * 强制走 SHADOW 的 rootAkCode 白名单（全局 mode != OFF 且未命中 enforceWhitelist 时生效）。
     */
    private Set<String> shadowWhitelist = new HashSet<>();

    /**
     * 请求未传 max_tokens / max_completion_tokens 时的全局默认输出封顶。
     */
    private int defaultMaxOutputTokens = FALLBACK_DEFAULT_MAX_OUTPUT_TOKENS;

    /**
     * 按模型名覆写默认输出封顶 Token 数。
     */
    private Map<String, Integer> modelDefaultMaxOutputTokens = new HashMap<>();

    /**
     * 单张多模态图片的固定输入估算 Token 数（避免按 Base64 字节长度误冻）。
     */
    private int imageFixedTokens = 1000;

    /**
     * 非流式请求预冻结过期时间（毫秒，默认 5 分钟）。
     */
    private long nonStreamFreezeExpireMs = DEFAULT_NON_STREAM_FREEZE_EXPIRE_MS;

    /**
     * SSE 流式请求预冻结过期时间（毫秒，默认 35 分钟，高于 30 分钟 SSE 超时）。
     */
    private long streamFreezeExpireMs = DEFAULT_STREAM_FREEZE_EXPIRE_MS;

    /**
     * Redis Stream 微批消费与 PEL 崩溃恢复配置（PR-3 默认关闭后台轮询）。
     */
    private StreamProperties stream = new StreamProperties();

    /**
     * MySQL Outbox 后台投递配置（PR-3 默认关闭后台轮询）。
     */
    private OutboxProperties outbox = new OutboxProperties();

    /**
     * 僵尸冻结 Reaper 后台回收配置（PR-5 默认关闭后台轮询）。
     */
    private ReaperProperties reaper = new ReaperProperties();

    /**
     * 三层对账后台任务与熔断阈值配置（PR-5 默认关闭后台轮询）。
     */
    private ReconcileProperties reconcile = new ReconcileProperties();

    /**
     * Redis 故障熔断与分级降级配置（RFC §7.2）。
     */
    private CircuitBreakerProperties circuitBreaker = new CircuitBreakerProperties();

    public long getEffectiveNonStreamFreezeExpireMs() {
        return nonStreamFreezeExpireMs > 0L ? nonStreamFreezeExpireMs : DEFAULT_NON_STREAM_FREEZE_EXPIRE_MS;
    }

    public long getEffectiveStreamFreezeExpireMs() {
        return streamFreezeExpireMs > 0L ? streamFreezeExpireMs : DEFAULT_STREAM_FREEZE_EXPIRE_MS;
    }

    public int getEffectiveShardCount() {
        if(shardCount <= 0) {
            throw new IllegalArgumentException("shardCount must be positive, got: " + shardCount);
        }
        return shardCount;
    }

    public int getEffectiveGrayPercent() {
        if(grayPercent <= 0) {
            return 0;
        }
        return Math.min(grayPercent, 100);
    }

    public int resolveDefaultMaxOutputTokens(String model) {
        if(StringUtils.isNotBlank(model) && modelDefaultMaxOutputTokens != null) {
            Integer configured = modelDefaultMaxOutputTokens.get(model);
            if(configured != null && configured > 0) {
                return configured;
            }
        }
        return defaultMaxOutputTokens > 0 ? defaultMaxOutputTokens : FALLBACK_DEFAULT_MAX_OUTPUT_TOKENS;
    }

    @Data
    public static class StreamProperties {
        private String groupName = "quota-commit-cg";
        private int batchSize = 100;
        private long pelIdleMs = 30_000L;
        private int maxDeliveryCount = 5;
        private int trimMaxLenFallback = 1_000_000;
        private int trimLimit = 1000;
        private boolean consumerEnabled = false;
        private boolean pelRecoveryEnabled = false;
    }

    @Data
    public static class OutboxProperties {
        private static final List<Integer> DEFAULT_BACKOFF_SECONDS =
                Collections.unmodifiableList(Arrays.asList(5, 30, 120, 600, 1800));

        private int batchSize = 50;
        private int leaseSeconds = 120;
        private int maxRetries = 5;
        private List<Integer> backoffSeconds = new ArrayList<>(DEFAULT_BACKOFF_SECONDS);
        private boolean relayEnabled = false;

        /**
         * 根据 1-based 重试次数返回退避秒数；超出数组长度时钳位至最后一项。
         */
        public int resolveBackoffSeconds(int retryCount) {
            List<Integer> schedule = (backoffSeconds == null || backoffSeconds.isEmpty())
                    ? DEFAULT_BACKOFF_SECONDS
                    : backoffSeconds;
            int idx = Math.max(0, Math.min(retryCount - 1, schedule.size() - 1));
            Integer seconds = schedule.get(idx);
            return (seconds != null && seconds > 0) ? seconds : DEFAULT_BACKOFF_SECONDS.get(0);
        }
    }

    @Data
    public static class ReaperProperties {
        private static final int DEFAULT_BATCH_SIZE = 200;
        private static final int DEFAULT_LOCK_LEASE_SECONDS = 30;

        private boolean enabled = false;
        private long pollIntervalMs = 15_000L;
        private int batchSize = DEFAULT_BATCH_SIZE;
        private int lockLeaseSeconds = DEFAULT_LOCK_LEASE_SECONDS;
        private boolean scanShadow = false;

        public int getEffectiveBatchSize() {
            return batchSize > 0 ? batchSize : DEFAULT_BATCH_SIZE;
        }

        public int getEffectiveLockLeaseSeconds() {
            return lockLeaseSeconds > 0 ? lockLeaseSeconds : DEFAULT_LOCK_LEASE_SECONDS;
        }
    }

    @Data
    public static class ReconcileProperties {
        private static final BigDecimal DEFAULT_MAX_AUTO_FIX_CENTS = new BigDecimal("1000.0000");
        private static final BigDecimal DEFAULT_MAX_AUTO_FIX_RATIO = new BigDecimal("0.01");

        private boolean enabled = false;
        private long intervalMs = 3_600_000L;
        private BigDecimal maxAutoFixCents = DEFAULT_MAX_AUTO_FIX_CENTS;
        private BigDecimal maxAutoFixRatio = DEFAULT_MAX_AUTO_FIX_RATIO;

        public BigDecimal getEffectiveMaxAutoFixCents() {
            return (maxAutoFixCents != null && maxAutoFixCents.compareTo(BigDecimal.ZERO) >= 0)
                    ? maxAutoFixCents
                    : DEFAULT_MAX_AUTO_FIX_CENTS;
        }

        public BigDecimal getEffectiveMaxAutoFixRatio() {
            return (maxAutoFixRatio != null && maxAutoFixRatio.compareTo(BigDecimal.ZERO) >= 0)
                    ? maxAutoFixRatio
                    : DEFAULT_MAX_AUTO_FIX_RATIO;
        }
    }

    @Data
    public static class CircuitBreakerProperties {
        private static final String DEFAULT_CLUSTER_NAME = "default";
        private static final long DEFAULT_TIMEOUT_MS = 200L;
        private static final int DEFAULT_WINDOW_SECONDS = 10;
        private static final double DEFAULT_ERROR_RATE_THRESHOLD = 0.05d;
        private static final int DEFAULT_MIN_SAMPLES = 20;
        private static final int DEFAULT_CONSECUTIVE_FAILURE_THRESHOLD = 20;
        private static final int DEFAULT_OPEN_COOLDOWN_SECONDS = 30;
        private static final int DEFAULT_HALF_OPEN_PROBE_COUNT = 5;
        private static final BigDecimal DEFAULT_FAIL_CLOSED_QUOTA_THRESHOLD_YUAN = new BigDecimal("50.00");
        private static final double DEFAULT_FAIL_OPEN_LOCAL_QPS_PER_AK = 5.0d;
        private static final long DEFAULT_FAIL_OPEN_LIMITER_MAX_SIZE = 10_000L;
        private static final long DEFAULT_FAIL_OPEN_LIMITER_EXPIRE_MINUTES = 10L;

        private boolean enabled = true;
        private String clusterName = DEFAULT_CLUSTER_NAME;
        private long timeoutMs = DEFAULT_TIMEOUT_MS;
        private int windowSeconds = DEFAULT_WINDOW_SECONDS;
        private double errorRateThreshold = DEFAULT_ERROR_RATE_THRESHOLD;
        private int minSamples = DEFAULT_MIN_SAMPLES;
        private int consecutiveFailureThreshold = DEFAULT_CONSECUTIVE_FAILURE_THRESHOLD;
        private int openCooldownSeconds = DEFAULT_OPEN_COOLDOWN_SECONDS;
        private int halfOpenProbeCount = DEFAULT_HALF_OPEN_PROBE_COUNT;
        private BigDecimal failClosedQuotaThresholdYuan = DEFAULT_FAIL_CLOSED_QUOTA_THRESHOLD_YUAN;
        private double failOpenLocalQpsPerAk = DEFAULT_FAIL_OPEN_LOCAL_QPS_PER_AK;
        private long failOpenLimiterMaxSize = DEFAULT_FAIL_OPEN_LIMITER_MAX_SIZE;
        private long failOpenLimiterExpireMinutes = DEFAULT_FAIL_OPEN_LIMITER_EXPIRE_MINUTES;

        public String getEffectiveClusterName() {
            return StringUtils.isNotBlank(clusterName) ? clusterName.trim() : DEFAULT_CLUSTER_NAME;
        }

        public long getEffectiveTimeoutMs() {
            return timeoutMs > 0L ? timeoutMs : DEFAULT_TIMEOUT_MS;
        }

        public int getEffectiveWindowSeconds() {
            return windowSeconds > 0 ? windowSeconds : DEFAULT_WINDOW_SECONDS;
        }

        public double getEffectiveErrorRateThreshold() {
            return (!Double.isNaN(errorRateThreshold) && errorRateThreshold > 0.0d && errorRateThreshold <= 1.0d)
                    ? errorRateThreshold
                    : DEFAULT_ERROR_RATE_THRESHOLD;
        }

        public int getEffectiveMinSamples() {
            return minSamples > 0 ? minSamples : DEFAULT_MIN_SAMPLES;
        }

        public int getEffectiveConsecutiveFailureThreshold() {
            return consecutiveFailureThreshold > 0
                    ? consecutiveFailureThreshold
                    : DEFAULT_CONSECUTIVE_FAILURE_THRESHOLD;
        }

        public int getEffectiveOpenCooldownSeconds() {
            return openCooldownSeconds > 0 ? openCooldownSeconds : DEFAULT_OPEN_COOLDOWN_SECONDS;
        }

        public int getEffectiveHalfOpenProbeCount() {
            return halfOpenProbeCount > 0 ? halfOpenProbeCount : DEFAULT_HALF_OPEN_PROBE_COUNT;
        }

        public BigDecimal getEffectiveFailClosedQuotaThresholdYuan() {
            return (failClosedQuotaThresholdYuan != null && failClosedQuotaThresholdYuan.compareTo(BigDecimal.ZERO) >= 0)
                    ? failClosedQuotaThresholdYuan
                    : DEFAULT_FAIL_CLOSED_QUOTA_THRESHOLD_YUAN;
        }

        public double getEffectiveFailOpenLocalQpsPerAk() {
            return (!Double.isNaN(failOpenLocalQpsPerAk) && failOpenLocalQpsPerAk > 0.0d)
                    ? failOpenLocalQpsPerAk
                    : DEFAULT_FAIL_OPEN_LOCAL_QPS_PER_AK;
        }

        public long getEffectiveFailOpenLimiterMaxSize() {
            return failOpenLimiterMaxSize > 0L ? failOpenLimiterMaxSize : DEFAULT_FAIL_OPEN_LIMITER_MAX_SIZE;
        }

        public long getEffectiveFailOpenLimiterExpireMinutes() {
            return failOpenLimiterExpireMinutes > 0L
                    ? failOpenLimiterExpireMinutes
                    : DEFAULT_FAIL_OPEN_LIMITER_EXPIRE_MINUTES;
        }
    }
}
