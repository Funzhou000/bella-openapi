package com.ke.bella.openapi.intercept;

import com.ke.bella.openapi.EndpointContext;
import com.ke.bella.openapi.EndpointProcessData;
import com.ke.bella.openapi.apikey.ApikeyInfo;
import com.ke.bella.openapi.billing.quota.QuotaCircuitBreaker;
import com.ke.bella.openapi.billing.quota.QuotaFallbackPolicy;
import com.ke.bella.openapi.billing.quota.QuotaLedgerException;
import com.ke.bella.openapi.billing.quota.QuotaMetricsRecorder;
import com.ke.bella.openapi.billing.quota.QuotaRouteDecision;
import com.ke.bella.openapi.billing.quota.QuotaRouteResolver;
import com.ke.bella.openapi.common.exception.BellaException;
import com.ke.bella.openapi.protocol.tts.realtime.RealtimeTtsConstants;
import com.ke.bella.openapi.service.ApikeyService;
import com.ke.bella.openapi.utils.MatchUtils;
import com.ke.bella.openapi.utils.DateTimeUtils;
import org.redisson.client.RedisException;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.handler.HandlerInterceptorAdapter;

import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import java.math.BigDecimal;
import java.util.concurrent.TimeUnit;

import static com.ke.bella.openapi.server.intercept.ConcurrentStartInterceptor.ASYNC_REQUEST_MARKER;

@Component
public class MonthQuotaInterceptor extends HandlerInterceptorAdapter {
    private static final BigDecimal CENTS_PER_YUAN = BigDecimal.valueOf(100);

    @Autowired
    private ApikeyService apikeyService;
    @Autowired(required = false)
    private QuotaRouteResolver quotaRouteResolver;
    @Autowired(required = false)
    private QuotaCircuitBreaker quotaCircuitBreaker;
    @Autowired(required = false)
    private QuotaFallbackPolicy quotaFallbackPolicy;
    @Autowired(required = false)
    private QuotaMetricsRecorder quotaMetricsRecorder;

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
        if(Boolean.TRUE.equals(request.getAttribute(ASYNC_REQUEST_MARKER))) {
            return true;
        }
        if(isRealtimeTtsWebSocketUpgrade(request)) {
            return true;
        }
        ApikeyInfo apikey = EndpointContext.getApikey();
        String currentMonth = DateTimeUtils.getCurrentMonth();
        if(!shouldGuardWithCircuitBreaker(apikey)) {
            checkChildAndParentQuota(apikey, currentMonth);
            return true;
        }

        QuotaCircuitBreaker.Permit permit = quotaCircuitBreaker.tryAcquire();
        if(!permit.isAllowed()) {
            quotaFallbackPolicy.enforce(apikey, EndpointContext.getProcessData());
            return true;
        }
        long startNs = System.nanoTime();
        boolean recorded = false;
        try {
            checkChildAndParentQuota(apikey, currentMonth);
            quotaCircuitBreaker.recordSuccess(permit, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs));
            recorded = true;
            return true;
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
            return true;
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
        // 非子ak 或 已指定额度的子ak
        if(apikey.getParentInfo() == null
                || (apikey.getMonthQuota() != null && apikey.getMonthQuota().compareTo(BigDecimal.ZERO) > 0)) {
            BigDecimal quotaYuan = apikey.getMonthQuota() == null ? BigDecimal.ZERO : apikey.getMonthQuota();
            BigDecimal costCents = apikeyService.loadAdmissionCost(apikey.getCode(), apikey.getParentCode(), currentMonth);
            BigDecimal safeCostCents = costCents == null ? BigDecimal.ZERO : costCents;
            if(safeCostCents.compareTo(quotaYuan.multiply(CENTS_PER_YUAN)) >= 0) {
                String msg = "已达每月额度上限, limit:" + quotaYuan + ", cost:" + safeCostCents.movePointLeft(2);
                EndpointContext.markPreChannelFailure(EndpointProcessData.FailureStage.ADMISSION);
                throw new BellaException.RateLimitException(msg);
            }
        }
        // 父ak的总额度不能超出（父 AK 自身为根 AK，parentAkCode 显式传 ""）
        if(apikey.getParentInfo() != null) {
            BigDecimal parentQuotaYuan = apikey.getParentInfo().getMonthQuota() == null
                    ? BigDecimal.ZERO
                    : apikey.getParentInfo().getMonthQuota();
            BigDecimal parentCostCents = apikeyService.loadAdmissionCost(apikey.getParentCode(), "", currentMonth);
            BigDecimal safeParentCostCents = parentCostCents == null ? BigDecimal.ZERO : parentCostCents;
            if(safeParentCostCents.compareTo(parentQuotaYuan.multiply(CENTS_PER_YUAN)) >= 0) {
                String msg = "主ak的总额度已达上限, limit:" + parentQuotaYuan + ", cost:" + safeParentCostCents.movePointLeft(2);
                EndpointContext.markPreChannelFailure(EndpointProcessData.FailureStage.ADMISSION);
                throw new BellaException.RateLimitException(msg);
            }
        }
    }

    private boolean isRealtimeTtsWebSocketUpgrade(HttpServletRequest request) {
        return "websocket".equalsIgnoreCase(request.getHeader("Upgrade"))
                && MatchUtils.matchUrl(RealtimeTtsConstants.ENDPOINT_PATTERN, request.getRequestURI());
    }
}
