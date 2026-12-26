package com.ke.bella.openapi.intercept;

import com.ke.bella.openapi.EndpointContext;
import com.ke.bella.openapi.EndpointProcessData;
import com.ke.bella.openapi.apikey.ApikeyInfo;
import com.ke.bella.openapi.common.exception.BellaException;
import com.ke.bella.openapi.protocol.tts.realtime.RealtimeTtsConstants;
import com.ke.bella.openapi.service.ApikeyService;
import com.ke.bella.openapi.utils.MatchUtils;
import com.ke.bella.openapi.utils.DateTimeUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.handler.HandlerInterceptorAdapter;

import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import java.math.BigDecimal;

import static com.ke.bella.openapi.server.intercept.ConcurrentStartInterceptor.ASYNC_REQUEST_MARKER;

@Component
public class MonthQuotaInterceptor extends HandlerInterceptorAdapter {
    private static final BigDecimal CENTS_PER_YUAN = BigDecimal.valueOf(100);

    @Autowired
    private ApikeyService apikeyService;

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
        return true;
    }

    private boolean isRealtimeTtsWebSocketUpgrade(HttpServletRequest request) {
        return "websocket".equalsIgnoreCase(request.getHeader("Upgrade"))
                && MatchUtils.matchUrl(RealtimeTtsConstants.ENDPOINT_PATTERN, request.getRequestURI());
    }
}
