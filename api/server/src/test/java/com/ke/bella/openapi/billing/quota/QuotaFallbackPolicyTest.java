package com.ke.bella.openapi.billing.quota;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.math.BigDecimal;

import org.junit.Before;
import org.junit.Test;

import com.ke.bella.openapi.EndpointProcessData;
import com.ke.bella.openapi.apikey.ApikeyInfo;
import com.ke.bella.openapi.common.EntityConstants;
import com.ke.bella.openapi.common.exception.BellaException;

/**
 * {@link QuotaFallbackPolicy} 单元测试（验证分级白名单、父子额度继承、有界 Caffeine 缓存与防双重限流）。
 */
public class QuotaFallbackPolicyTest {

    private QuotaBillingProperties properties;
    private QuotaFallbackPolicy policy;

    @Before
    public void setUp() {
        properties = new QuotaBillingProperties();
        policy = new QuotaFallbackPolicy(properties);
    }

    @Test
    public void enforceMapsFailClosedTo503AndRateLimitedTo429WithAdmissionFailureStage() {
        // Case A: person AK -> 503 ServiceUnavailableException + ADMISSION / NOT_APPLICABLE
        ApikeyInfo personAk = ak("ak-person-1", EntityConstants.PERSON, new BigDecimal("500.00"), null);
        EndpointProcessData personData = new EndpointProcessData();
        try {
            policy.enforce(personAk, personData);
            fail("Expected 503 ServiceUnavailableException for person AK");
        } catch (BellaException.ServiceUnavailableException e) {
            assertEquals(Integer.valueOf(503), e.getHttpCode());
        }
        assertEquals(EndpointProcessData.FailureStage.ADMISSION, personData.getFailureStage());
        assertEquals(EndpointProcessData.CostExpectation.NOT_APPLICABLE, personData.getCostExpectation());

        // Case B: org AK 触发单机本地低水位限流 -> 第 1 次放行，紧接突发请求 429 + ADMISSION / NOT_APPLICABLE
        properties.getCircuitBreaker().setFailOpenLocalQpsPerAk(1.0d);
        ApikeyInfo orgAk = ak("ak-org-burst", EntityConstants.ORG, new BigDecimal("1000.00"), null);
        EndpointProcessData first = new EndpointProcessData();
        assertEquals(QuotaFallbackAction.FAIL_OPEN_ALLOWED, policy.enforce(orgAk, first));
        assertTrue(first.isQuotaFallbackOpen());

        EndpointProcessData second = new EndpointProcessData();
        try {
            policy.enforce(orgAk, second);
            fail("Expected 429 RateLimitException when local fail-open limiter rejects burst");
        } catch (BellaException.RateLimitException e) {
            assertEquals(Integer.valueOf(429), e.getHttpCode());
        }
        assertEquals(EndpointProcessData.FailureStage.ADMISSION, second.getFailureStage());
        assertEquals(EndpointProcessData.CostExpectation.NOT_APPLICABLE, second.getCostExpectation());
    }

    @Test
    public void caffeineLimiterCacheRespectsMaximumSizeBound() {
        properties.getCircuitBreaker().setFailOpenLimiterMaxSize(10L);
        QuotaFallbackPolicy boundedPolicy = new QuotaFallbackPolicy(properties);

        for (int i = 0; i < 100; i++) {
            ApikeyInfo orgAk = ak("ak-org-" + i, EntityConstants.ORG, new BigDecimal("500.00"), null);
            boundedPolicy.evaluate(orgAk, new EndpointProcessData());
        }
        assertTrue("Expected bounded Caffeine cache size <= 10, got: " + boundedPolicy.estimatedLimiterCacheSize(),
                boundedPolicy.estimatedLimiterCacheSize() <= 10L);
    }

    /**
     * TODO(Funzhou): 验证 ownerType 与低额阈值（默认 50.00 元）全部边界：
     * - null apikey / blank code / person / project / console / null ownerType 一律 false；
     * - org / system 且额度为 null / 0 / 50.00（精确等于阈值）一律 false；
     * - org / system 且额度为 50.01（严格高于阈值）返回 true。
     */
    @Test
    public void classifyOwnerTypeAndLowQuotaThresholdBoundaries() {
        throw new UnsupportedOperationException("TODO(Funzhou): implement classifyOwnerTypeAndLowQuotaThresholdBoundaries");
    }

    /**
     * TODO(Funzhou): 验证父子 AK 继承与更严格上限语义：
     * - org 父 AK（1000.00）下子 AK A（monthQuota=null 或 0）共享父额度 -> eligible=true；
     * - org 父 AK（1000.00）下子 AK B（monthQuota=20.00 <= 50.00）取更小值 -> eligible=false；
     * - 子 AK ownerType 缺失时回退继承父 AK ownerType（如父为 org 且子额度 100.00 -> true）；
     * - 父 AK 额度为 30.00（<= 50.00）即使子 AK 配了 200.00，也必须取较小值 30.00 -> false。
     */
    @Test
    public void childAkInheritanceResolvesParentQuotaAndStricterChildCap() {
        throw new UnsupportedOperationException("TODO(Funzhou): implement childAkInheritanceResolvesParentQuotaAndStricterChildCap");
    }

    /**
     * TODO(Funzhou): 验证单机低水位令牌桶在突发流量下放行首请求并快速拦截后续请求为 FAIL_OPEN_RATE_LIMITED，
     * 且被限流请求不得置 quotaFallbackOpen=true；同时验证不同 AK 互相隔离（akA 限流不影响 akB 首请求放行）。
     */
    @Test
    public void failOpenLocalRateLimiterAllowsFirstAndThrottlesBurstTo429() {
        throw new UnsupportedOperationException("TODO(Funzhou): implement failOpenLocalRateLimiterAllowsFirstAndThrottlesBurstTo429");
    }

    /**
     * TODO(Funzhou): 验证同请求防双重限流短路：
     * 在 localQps=1.0 下，同一请求在 Interceptor 阶段放行并置 processData.quotaFallbackOpen=true 后，
     * 紧接着 Controller 阶段再次 evaluate 同一 processData 必须直接返回 FAIL_OPEN_ALLOWED，
     * 绝不二次消耗令牌导致自我误杀 429！
     */
    @Test
    public void sameRequestAlreadyMarkedFallbackOpenShortCircuitsWithoutDoubleConsumingToken() {
        throw new UnsupportedOperationException("TODO(Funzhou): implement sameRequestAlreadyMarkedFallbackOpenShortCircuitsWithoutDoubleConsumingToken");
    }

    private static ApikeyInfo ak(String code, String ownerType, BigDecimal monthQuotaYuan, ApikeyInfo parent) {
        return ApikeyInfo.builder()
                .code(code)
                .ownerType(ownerType)
                .monthQuota(monthQuotaYuan)
                .parentCode(parent != null ? parent.getCode() : "")
                .parentInfo(parent)
                .build();
    }
}
