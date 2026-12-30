package com.ke.bella.openapi.billing.quota;

import java.math.BigDecimal;
import java.util.concurrent.TimeUnit;

import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.google.common.util.concurrent.RateLimiter;
import com.ke.bella.openapi.EndpointProcessData;
import com.ke.bella.openapi.apikey.ApikeyInfo;
import com.ke.bella.openapi.common.EntityConstants;
import com.ke.bella.openapi.common.exception.BellaException;

import lombok.extern.slf4j.Slf4j;

/**
 * Redis 配额账本熔断后的分级降级策略（RFC-001 V1.1 §7.2）。
 * <p>
 * <ul>
 *     <li>个人 / 低额试用 / 非白名单 {@code ownerType} → {@link QuotaFallbackAction#FAIL_CLOSED}（503）；</li>
 *     <li>企业 {@code org} / {@code system} 且有效月额度严格高于阈值 → {@link QuotaFallbackAction#FAIL_OPEN_ALLOWED}
 *         或触发单机有界 Caffeine + Guava {@link RateLimiter} 低水位限流（429）；</li>
 *     <li>通过 {@link EndpointProcessData#isQuotaFallbackOpen()} 防止同一请求在 Interceptor 与 Controller 被二次扣减令牌，
 *         且该标记可序列化落盘供 Redis 恢复后走 {@code compensateMissingBilling} 幂等补账。</li>
 * </ul>
 */
@Slf4j
@Component
public class QuotaFallbackPolicy {

    private final QuotaBillingProperties properties;
    private final Cache<String, RateLimiter> localLimiters;

    @Autowired
    public QuotaFallbackPolicy(QuotaBillingProperties properties) {
        this(properties, buildLimiterCache(properties));
    }

    QuotaFallbackPolicy(QuotaBillingProperties properties, Cache<String, RateLimiter> localLimiters) {
        if(properties == null) {
            throw new IllegalArgumentException("properties must not be null");
        }
        if(localLimiters == null) {
            throw new IllegalArgumentException("localLimiters must not be null");
        }
        this.properties = properties;
        this.localLimiters = localLimiters;
    }

    /**
     * 判断该 AK（含父子继承关系）是否具备 {@code Fail-Open} 降级放行资格。
     * <p>
     * 实现契约：
     * <ol>
     *     <li>若 {@code apikey == null}，返回 {@code false}；</li>
     *     <li>解析有效 {@code ownerType}：优先 {@code apikey.getOwnerType()}（非空白），
     *         否则回退 {@code apikey.getParentInfo() != null ? apikey.getParentInfo().getOwnerType() : null}；
     *         仅当忽略大小写匹配 {@link EntityConstants#SYSTEM} 或 {@link EntityConstants#ORG} 时继续，
     *         其余（{@code person} / {@code project} / {@code console} / {@code null} / 空白）一律保守返回 {@code false}；</li>
     *     <li>解析有效 {@code monthQuota}：分别提取 {@code apikey.getMonthQuota()} 与
     *         {@code apikey.getParentInfo().getMonthQuota()} 中严格大于 0 的额度（null 或 {@code <= 0} 视为未设置）；
     *         <ul>
     *             <li>两者皆为正：取更严格上限 {@code childQuota.min(parentQuota)}；</li>
     *             <li>仅其一为正：取该正值（子 AK 共享父额度时自动继承父额度）；</li>
     *             <li>皆无正值：保守返回 {@code false}；</li>
     *         </ul>
     *     </li>
     *     <li>仅当 {@code effectiveQuota.compareTo(properties.getCircuitBreaker().getEffectiveFailClosedQuotaThresholdYuan()) > 0}
     *         （严格高于阈值）时返回 {@code true}，{@code <= 阈值} 返回 {@code false}。</li>
     * </ol>
     */
    public boolean isFailOpenEligible(ApikeyInfo apikey) {
		if (apikey==null){
			return  false;
		}

		String ownerType = StringUtils.trimToNull(apikey.getOwnerType());
		if(ownerType==null&&apikey.getParentInfo()!=null){
			ownerType = StringUtils.trimToNull(apikey.getParentInfo().getOwnerType());
		}
		if (!EntityConstants.ORG.equalsIgnoreCase(ownerType) && !EntityConstants.SYSTEM.equalsIgnoreCase(ownerType)) {
			return false;
		}
		// 3. 解析父子有效月额度（> 0 才算有效；双正取 min，单正取该值，皆空返 false）
		BigDecimal childQuota = positiveOrNull(apikey.getMonthQuota());
		BigDecimal parentQuota = apikey.getParentInfo() != null
			? positiveOrNull(apikey.getParentInfo().getMonthQuota())
			: null;
		BigDecimal effectiveQuota;
		// TODO: 4 选 1 赋值 effectiveQuota（都为 null 时直接 return false）
		if (childQuota != null && parentQuota != null) {
			effectiveQuota = childQuota.min(parentQuota);
		} else if (childQuota != null) {
			effectiveQuota = childQuota;
		} else if (parentQuota != null) {
			effectiveQuota = parentQuota;
		} else  {
			return false;
		}
		// 4. 严格大于低额阈值（注意用 compareTo，不要用 equals）
		BigDecimal threshold = properties.getCircuitBreaker().getEffectiveFailClosedQuotaThresholdYuan();

		return effectiveQuota.compareTo(threshold) > 0;


	}
	private static BigDecimal positiveOrNull(BigDecimal quota) {
		return (quota != null && quota.compareTo(BigDecimal.ZERO) > 0) ? quota : null;
	}

    /**
     * 在熔断器 {@code OPEN} 或 Redis 基础设施异常时，给出本次请求的分级降级决策。
     * <p>
     * 实现契约：
     * <ol>
     *     <li><b>同请求防双重限流短路</b>：若 {@code processData != null && processData.isQuotaFallbackOpen()}，
     *         直接返回 {@link QuotaFallbackAction#FAIL_OPEN_ALLOWED}（绝不二次消耗本地令牌）；</li>
     *     <li><b>分级资格判定</b>：若 {@code !isFailOpenEligible(apikey) || StringUtils.isBlank(apikey.getCode())}，
     *         返回 {@link QuotaFallbackAction#FAIL_CLOSED}；</li>
     *     <li><b>单机低水位非阻塞限流</b>：调用 {@link #getOrCreateLimiter(String)}（传入 {@code apikey.getCode().trim()}）
     *         获取有界 Caffeine 缓存中的 Guava {@link RateLimiter}，执行非阻塞 {@code limiter.tryAcquire()}：
     *         <ul>
     *             <li>获令牌成功：若 {@code processData != null} 置 {@code processData.setQuotaFallbackOpen(true)}，
     *                 打 WARN 日志并返回 {@link QuotaFallbackAction#FAIL_OPEN_ALLOWED}；</li>
     *             <li>获令牌失败：打 WARN 日志并返回 {@link QuotaFallbackAction#FAIL_OPEN_RATE_LIMITED}
     *                 （<b>不置</b> {@code quotaFallbackOpen}）。</li>
     *         </ul>
     *     </li>
     * </ol>
     */
    public QuotaFallbackAction evaluate(ApikeyInfo apikey, EndpointProcessData processData) {
        // TODO(Funzhou): 实现同请求短路、资格判定及非阻塞 Caffeine + Guava RateLimiter 限流
        throw new UnsupportedOperationException("TODO(Funzhou): implement evaluate(ApikeyInfo, EndpointProcessData)");
    }

    /**
     * 执行分级降级并直接映射网关标准 HTTP 异常（503 / 429）。
     */
    public QuotaFallbackAction enforce(ApikeyInfo apikey, EndpointProcessData processData) {
        QuotaFallbackAction action = evaluate(apikey, processData);
        if(action == QuotaFallbackAction.FAIL_CLOSED) {
            markAdmissionFailure(processData);
            throw new BellaException.ServiceUnavailableException("配额服务暂时不可用，请稍后重试");
        }
        if(action == QuotaFallbackAction.FAIL_OPEN_RATE_LIMITED) {
            markAdmissionFailure(processData);
            throw new BellaException.RateLimitException("配额服务降级中，已触发单机低水位限流，请稍后重试");
        }
        return action;
    }

    protected void markAdmissionFailure(EndpointProcessData processData) {
        if(processData != null) {
            processData.setFailureStage(EndpointProcessData.FailureStage.ADMISSION);
            processData.setCostExpectation(EndpointProcessData.CostExpectation.NOT_APPLICABLE);
        }
    }

    protected RateLimiter getOrCreateLimiter(String akCode) {
        double qps = properties.getCircuitBreaker().getEffectiveFailOpenLocalQpsPerAk();
        RateLimiter limiter = localLimiters.get(akCode, key -> RateLimiter.create(qps));
        if(Math.abs(limiter.getRate() - qps) > 1e-6d) {
            limiter.setRate(qps);
        }
        return limiter;
    }

    long estimatedLimiterCacheSize() {
        localLimiters.cleanUp();
        return localLimiters.estimatedSize();
    }

    void invalidateAllLimiters() {
        localLimiters.invalidateAll();
    }

    private static Cache<String, RateLimiter> buildLimiterCache(QuotaBillingProperties properties) {
        if(properties == null) {
            throw new IllegalArgumentException("properties must not be null");
        }
        QuotaBillingProperties.CircuitBreakerProperties cb = properties.getCircuitBreaker();
        return Caffeine.newBuilder()
                .maximumSize(cb.getEffectiveFailOpenLimiterMaxSize())
                .expireAfterAccess(cb.getEffectiveFailOpenLimiterExpireMinutes(), TimeUnit.MINUTES)
                .build();
    }
}
