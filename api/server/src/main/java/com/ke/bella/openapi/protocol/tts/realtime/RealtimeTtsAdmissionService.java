package com.ke.bella.openapi.protocol.tts.realtime;

import com.ke.bella.openapi.EndpointContext;
import com.ke.bella.openapi.apikey.ApikeyInfo;
import com.ke.bella.openapi.billing.quota.QuotaCircuitBreaker;
import com.ke.bella.openapi.billing.quota.QuotaFallbackPolicy;
import com.ke.bella.openapi.billing.quota.QuotaLedgerException;
import com.ke.bella.openapi.billing.quota.QuotaMetricsRecorder;
import com.ke.bella.openapi.billing.quota.QuotaRouteDecision;
import com.ke.bella.openapi.billing.quota.QuotaRouteResolver;
import com.ke.bella.openapi.common.exception.BellaException;
import com.ke.bella.openapi.protocol.ChannelRouter;
import com.ke.bella.openapi.protocol.limiter.LimiterManager;
import com.ke.bella.openapi.protocol.limiter.QpsCheckResult;
import com.ke.bella.openapi.protocol.limiter.QpsLimiterManager;
import com.ke.bella.openapi.service.ApikeyService;
import com.ke.bella.openapi.tables.pojos.ChannelDB;
import com.ke.bella.openapi.utils.DateTimeUtils;
import org.redisson.client.RedisException;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.concurrent.TimeUnit;

@Service
public class RealtimeTtsAdmissionService {
    @Autowired
    private QpsLimiterManager qpsLimiterManager;
    @Autowired
    private ApikeyService apikeyService;
    @Autowired
    private ChannelRouter router;
    @Autowired
    private LimiterManager limiterManager;
    @Autowired(required = false)
    private QuotaRouteResolver quotaRouteResolver;
    @Autowired(required = false)
    private QuotaCircuitBreaker quotaCircuitBreaker;
    @Autowired(required = false)
    private QuotaFallbackPolicy quotaFallbackPolicy;
    @Autowired(required = false)
    private QuotaMetricsRecorder quotaMetricsRecorder;

    public ChannelDB admit(String endpoint, String model, ApikeyInfo apikey, boolean mock) {
        QpsCheckResult qps = qpsLimiterManager.checkLimit(apikey.getCode(), apikey.getQpsLimit());
        if(!qps.isAllowed()) {
            throw new BellaException.RateLimitException(
                    String.format("QPS 超过限制（当前: %d, 限制: %d），请 1 秒后重试", qps.getCurrentQps(), qps.getLimit()));
        }
        checkMonthQuota(apikey);
        ChannelDB channel = router.route(endpoint, model, apikey, mock);
        EndpointContext.setEndpointData(channel);
        if(!EndpointContext.getProcessData().isPrivate()) {
            limiterManager.incrementConcurrentCount(EndpointContext.getProcessData().getAkCode(), model);
        }
        return channel;
    }

    private static final BigDecimal CENTS_PER_YUAN = BigDecimal.valueOf(100);

    private void checkMonthQuota(ApikeyInfo apikey) {
        String currentMonth = DateTimeUtils.getCurrentMonth();
        if(!shouldGuardWithCircuitBreaker(apikey)) {
            checkChildAndParentQuota(apikey, currentMonth);
            return;
        }
        QuotaCircuitBreaker.Permit permit = quotaCircuitBreaker.tryAcquire();
        if(!permit.isAllowed()) {
            quotaFallbackPolicy.enforce(apikey, EndpointContext.getProcessData());
            return;
        }
        long startNs = System.nanoTime();
        boolean recorded = false;
        try {
            checkChildAndParentQuota(apikey, currentMonth);
            quotaCircuitBreaker.recordSuccess(permit, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs));
            recorded = true;
        } catch (BellaException.RateLimitException e) {
            // 业务 429 说明 Redis 工作正常，严禁计入熔断失败或降级
            quotaCircuitBreaker.recordSuccess(permit, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs));
            recorded = true;
            throw e;
        } catch (QuotaLedgerException | RedisException e) {
            quotaCircuitBreaker.recordInfraFailure(permit);
            recorded = true;
            if(quotaMetricsRecorder != null) {
                quotaMetricsRecorder.recordFreezeResult(QuotaMetricsRecorder.RESULT_INFRA_ERROR);
            }
            quotaFallbackPolicy.enforce(apikey, EndpointContext.getProcessData());
        } finally {
            if(!recorded) {
                quotaCircuitBreaker.recordInfraFailure(permit);
            }
        }
    }

    private boolean shouldGuardWithCircuitBreaker(ApikeyInfo apikey) {
        if(apikey == null || quotaRouteResolver == null || quotaCircuitBreaker == null
                || quotaFallbackPolicy == null || !quotaCircuitBreaker.isEnabled()) {
            return false;
        }
        QuotaRouteDecision route = quotaRouteResolver.resolve(apikey);
        return route != null && route.isEnforce();
    }

    private void checkChildAndParentQuota(ApikeyInfo apikey, String currentMonth) {
        if(apikey.getParentInfo() == null
                || (apikey.getMonthQuota() != null && apikey.getMonthQuota().compareTo(BigDecimal.ZERO) > 0)) {
            BigDecimal quotaYuan = apikey.getMonthQuota() == null ? BigDecimal.ZERO : apikey.getMonthQuota();
            BigDecimal costCents = apikeyService.loadAdmissionCost(apikey.getCode(), apikey.getParentCode(), currentMonth);
            BigDecimal safeCostCents = costCents == null ? BigDecimal.ZERO : costCents;
            if(safeCostCents.compareTo(quotaYuan.multiply(CENTS_PER_YUAN)) >= 0) {
                throw new BellaException.RateLimitException(
                        "已达每月额度上限, limit:" + quotaYuan + ", cost:" + safeCostCents.movePointLeft(2));
            }
        }
        if(apikey.getParentInfo() != null) {
            BigDecimal parentQuotaYuan = apikey.getParentInfo().getMonthQuota() == null
                    ? BigDecimal.ZERO
                    : apikey.getParentInfo().getMonthQuota();
            BigDecimal parentCostCents = apikeyService.loadAdmissionCost(apikey.getParentCode(), "", currentMonth);
            BigDecimal safeParentCostCents = parentCostCents == null ? BigDecimal.ZERO : parentCostCents;
            if(safeParentCostCents.compareTo(parentQuotaYuan.multiply(CENTS_PER_YUAN)) >= 0) {
                throw new BellaException.RateLimitException(
                        "主ak的总额度已达上限, limit:" + parentQuotaYuan + ", cost:" + safeParentCostCents.movePointLeft(2));
            }
        }
    }
}
