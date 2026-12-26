package com.ke.bella.openapi.intercept;

import static com.ke.bella.openapi.server.intercept.ConcurrentStartInterceptor.ASYNC_REQUEST_MARKER;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.util.ReflectionTestUtils;

import com.ke.bella.openapi.EndpointContext;
import com.ke.bella.openapi.EndpointProcessData;
import com.ke.bella.openapi.apikey.ApikeyInfo;
import com.ke.bella.openapi.common.exception.BellaException;
import com.ke.bella.openapi.service.ApikeyService;
import com.ke.bella.openapi.utils.DateTimeUtils;

/**
 * {@link MonthQuotaInterceptor} 单元测试（验证父子 AK 准入粗筛、BigDecimal 精确比较与 parentAkCode 透传）。
 */
public class MonthQuotaInterceptorTest {

    private ApikeyService apikeyService;
    private MonthQuotaInterceptor interceptor;

    @Before
    public void setUp() {
        apikeyService = mock(ApikeyService.class);
        interceptor = new MonthQuotaInterceptor();
        ReflectionTestUtils.setField(interceptor, "apikeyService", apikeyService);
    }

    @After
    public void tearDown() {
        EndpointContext.clearAll();
    }

    @Test
    public void preHandle_skipsAsyncDispatchAndRealtimeTtsWebsocketUpgrade() {
        MockHttpServletRequest asyncReq = new MockHttpServletRequest("POST", "/v1/chat/completions");
        asyncReq.setAttribute(ASYNC_REQUEST_MARKER, Boolean.TRUE);
        assertTrue(interceptor.preHandle(asyncReq, new MockHttpServletResponse(), new Object()));

        MockHttpServletRequest wsReq = new MockHttpServletRequest("GET", "/v1/audio/tts/stream");
        wsReq.addHeader("Upgrade", "websocket");
        assertTrue(interceptor.preHandle(wsReq, new MockHttpServletResponse(), new Object()));

        verify(apikeyService, never()).loadAdmissionCost(anyString(), anyString(), anyString());
    }

    @Test
    public void preHandle_enforceReadsUsedPlusFrozenWithExactBigDecimalBoundary() {
        String currentMonth = DateTimeUtils.getCurrentMonth();
        ApikeyInfo standalone = ApikeyInfo.builder()
                .code("ak-standalone")
                .monthQuota(new BigDecimal("0.01"))
                .build();
        EndpointContext.setApikey(standalone);
        MockHttpServletRequest req = new MockHttpServletRequest("POST", "/v1/chat/completions");

        // Case A: 0.9999 分 < 1.0000 分（仅差 1 微厘）-> 精确放行
        when(apikeyService.loadAdmissionCost("ak-standalone", null, currentMonth))
                .thenReturn(new BigDecimal("0.9999"));
        assertTrue(interceptor.preHandle(req, new MockHttpServletResponse(), new Object()));

        // Case B: 1.0000 分 == 1.0000 分（恰好触顶）-> 精确 429 拦截并标 ADMISSION / NOT_APPLICABLE
        when(apikeyService.loadAdmissionCost("ak-standalone", null, currentMonth))
                .thenReturn(new BigDecimal("1.0000"));
        try {
            interceptor.preHandle(req, new MockHttpServletResponse(), new Object());
            fail("Expected 429 RateLimitException when cost reaches exact monthQuota boundary");
        } catch (BellaException.RateLimitException e) {
            assertEquals(Integer.valueOf(429), e.getHttpCode());
        }
        assertEquals(EndpointProcessData.FailureStage.ADMISSION, EndpointContext.getProcessData().getFailureStage());
        assertEquals(EndpointProcessData.CostExpectation.NOT_APPLICABLE, EndpointContext.getProcessData().getCostExpectation());
    }

    @Test
    public void preHandle_childWithoutIndependentQuotaChecksParentWithEmptyParentAkCode() {
        ApikeyInfo parent = ApikeyInfo.builder().code("ak-parent").monthQuota(new BigDecimal("100.00")).build();
        ApikeyInfo child = ApikeyInfo.builder().code("ak-child").parentCode("ak-parent").parentInfo(parent).monthQuota(null).build();
        EndpointContext.setApikey(child);
        String currentMonth = DateTimeUtils.getCurrentMonth();
        when(apikeyService.loadAdmissionCost("ak-parent", "", currentMonth))
                .thenReturn(new BigDecimal("10000.0000"));
        MockHttpServletRequest req = new MockHttpServletRequest("POST", "/v1/chat/completions");
        try {
            interceptor.preHandle(req, new MockHttpServletResponse(), new Object());
            fail("Expected 429 RateLimitException when parent reaches exact monthQuota boundary");
        } catch (BellaException.RateLimitException e) {
            assertEquals(Integer.valueOf(429), e.getHttpCode());
        }
        verify(apikeyService, never()).loadAdmissionCost(eq("ak-child"), anyString(), anyString());
        verify(apikeyService).loadAdmissionCost("ak-parent", "", currentMonth);
        assertEquals(EndpointProcessData.FailureStage.ADMISSION, EndpointContext.getProcessData().getFailureStage());
        assertEquals(EndpointProcessData.CostExpectation.NOT_APPLICABLE, EndpointContext.getProcessData().getCostExpectation());
    }

    @Test
    public void preHandle_childWithIndependentQuotaChecksBothChildAndParent() {
        ApikeyInfo parent = ApikeyInfo.builder().code("ak-parent").monthQuota(new BigDecimal("100.00")).build();
        ApikeyInfo child = ApikeyInfo.builder().code("ak-child").parentCode("ak-parent").parentInfo(parent).monthQuota(new BigDecimal("10.00")).build();
        EndpointContext.setApikey(child);
        String currentMonth = DateTimeUtils.getCurrentMonth();
        when(apikeyService.loadAdmissionCost("ak-child", "ak-parent", currentMonth))
                .thenReturn(new BigDecimal("500.0000"));
        when(apikeyService.loadAdmissionCost("ak-parent", "", currentMonth))
                .thenReturn(new BigDecimal("8000.0000"));
        MockHttpServletRequest req = new MockHttpServletRequest("POST", "/v1/chat/completions");
        assertTrue(interceptor.preHandle(req, new MockHttpServletResponse(), new Object()));
        verify(apikeyService).loadAdmissionCost("ak-child", "ak-parent", currentMonth);
        verify(apikeyService).loadAdmissionCost("ak-parent", "", currentMonth);
    }
}
