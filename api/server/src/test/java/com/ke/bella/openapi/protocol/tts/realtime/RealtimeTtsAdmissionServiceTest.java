package com.ke.bella.openapi.protocol.tts.realtime;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.springframework.test.util.ReflectionTestUtils;

import com.ke.bella.openapi.EndpointContext;
import com.ke.bella.openapi.apikey.ApikeyInfo;
import com.ke.bella.openapi.billing.quota.QuotaBillingProperties;
import com.ke.bella.openapi.billing.quota.QuotaCircuitBreaker;
import com.ke.bella.openapi.billing.quota.QuotaFallbackPolicy;
import com.ke.bella.openapi.billing.quota.QuotaLedgerException;
import com.ke.bella.openapi.billing.quota.QuotaMetricsRecorder;
import com.ke.bella.openapi.billing.quota.QuotaMode;
import com.ke.bella.openapi.billing.quota.QuotaRouteResolver;
import com.ke.bella.openapi.common.EntityConstants;
import com.ke.bella.openapi.common.exception.BellaException;
import com.ke.bella.openapi.protocol.ChannelRouter;
import com.ke.bella.openapi.protocol.limiter.LimiterManager;
import com.ke.bella.openapi.protocol.limiter.QpsCheckResult;
import com.ke.bella.openapi.protocol.limiter.QpsLimiterManager;
import com.ke.bella.openapi.service.ApikeyService;
import com.ke.bella.openapi.tables.pojos.ChannelDB;
import com.ke.bella.openapi.utils.DateTimeUtils;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

/**
 * {@link RealtimeTtsAdmissionService} 熔断与分级降级单元测试。
 */
public class RealtimeTtsAdmissionServiceTest {

    private static final String ENDPOINT = "/v1/audio/tts/stream";
    private static final String MODEL = "tts-test";

    private RealtimeTtsAdmissionService service;
    private QpsLimiterManager qpsLimiterManager;
    private ApikeyService apikeyService;
    private ChannelRouter router;
    private LimiterManager limiterManager;
    private QuotaCircuitBreaker circuitBreaker;
    private QuotaMetricsRecorder metricsRecorder;
    private SimpleMeterRegistry registry;
    private ChannelDB channel;

    @Before
    public void setUp() {
        service = new RealtimeTtsAdmissionService();
        qpsLimiterManager = mock(QpsLimiterManager.class);
        apikeyService = mock(ApikeyService.class);
        router = mock(ChannelRouter.class);
        limiterManager = mock(LimiterManager.class);
        registry = new SimpleMeterRegistry();

        QuotaBillingProperties properties = new QuotaBillingProperties();
        properties.setMode(QuotaMode.ENFORCE);
        properties.setGrayPercent(100);
        properties.getCircuitBreaker().setFailOpenLocalQpsPerAk(5.0d);

        circuitBreaker = new QuotaCircuitBreaker(properties);
        metricsRecorder = new QuotaMetricsRecorder(registry, circuitBreaker);
        QuotaFallbackPolicy fallbackPolicy = new QuotaFallbackPolicy(properties, metricsRecorder);
        QuotaRouteResolver routeResolver = new QuotaRouteResolver(properties);

        ReflectionTestUtils.setField(service, "qpsLimiterManager", qpsLimiterManager);
        ReflectionTestUtils.setField(service, "apikeyService", apikeyService);
        ReflectionTestUtils.setField(service, "router", router);
        ReflectionTestUtils.setField(service, "limiterManager", limiterManager);
        ReflectionTestUtils.setField(service, "quotaRouteResolver", routeResolver);
        ReflectionTestUtils.setField(service, "quotaCircuitBreaker", circuitBreaker);
        ReflectionTestUtils.setField(service, "quotaFallbackPolicy", fallbackPolicy);
        ReflectionTestUtils.setField(service, "quotaMetricsRecorder", metricsRecorder);

        channel = new ChannelDB();
        channel.setChannelCode("ch-tts-1");
        channel.setVisibility(EntityConstants.PUBLIC);
        when(qpsLimiterManager.checkLimit(anyString(), org.mockito.ArgumentMatchers.any()))
                .thenReturn(QpsCheckResult.allowed(1L, 20));
        when(router.route(anyString(), anyString(), org.mockito.ArgumentMatchers.any(), anyBoolean()))
                .thenReturn(channel);
    }

    @After
    public void tearDown() {
        EndpointContext.clearAll();
    }

    @Test
    public void enforceCircuitOpenFailsClosed503ForPersonAndFailOpenForOrg() {
        for (int i = 0; i < 20; i++) {
            circuitBreaker.recordInfraFailure(circuitBreaker.tryAcquire());
        }
        assertEquals(QuotaCircuitBreaker.State.OPEN, circuitBreaker.getState());

        ApikeyInfo person = ApikeyInfo.builder()
                .code("ak-tts-person")
                .ownerType(EntityConstants.PERSON)
                .monthQuota(new BigDecimal("200.00"))
                .build();
        EndpointContext.setApikey(person);
        try {
            service.admit(ENDPOINT, MODEL, person, false);
            fail("Expected 503 for person AK when circuit breaker is OPEN");
        } catch (BellaException.ServiceUnavailableException e) {
            assertEquals(Integer.valueOf(503), e.getHttpCode());
        }
        verify(apikeyService, never()).loadAdmissionCost(anyString(), org.mockito.ArgumentMatchers.any(), anyString());

        EndpointContext.clearAll();
        ApikeyInfo org = ApikeyInfo.builder()
                .code("ak-tts-org")
                .ownerType(EntityConstants.ORG)
                .monthQuota(new BigDecimal("1000.00"))
                .build();
        EndpointContext.setApikey(org);
        ChannelDB admitted = service.admit(ENDPOINT, MODEL, org, false);
        assertSame(channel, admitted);
        assertTrue(EndpointContext.getProcessData().isQuotaFallbackOpen());
    }

    @Test
    public void business429DoesNotTripBreakerAndInfraErrorTripsAndDegrades() {
        String month = DateTimeUtils.getCurrentMonth();
        ApikeyInfo person = ApikeyInfo.builder()
                .code("ak-tts-429")
                .ownerType(EntityConstants.PERSON)
                .monthQuota(new BigDecimal("100.00"))
                .build();
        EndpointContext.setApikey(person);
        when(apikeyService.loadAdmissionCost("ak-tts-429", null, month))
                .thenReturn(new BigDecimal("10000.0000"));

        for (int i = 0; i < 25; i++) {
            try {
                service.admit(ENDPOINT, MODEL, person, false);
                fail("Expected business 429");
            } catch (BellaException.RateLimitException e) {
                assertEquals(Integer.valueOf(429), e.getHttpCode());
            }
        }
        assertEquals(QuotaCircuitBreaker.State.CLOSED, circuitBreaker.getState());
        assertEquals(0, circuitBreaker.getConsecutiveFailures());

        when(apikeyService.loadAdmissionCost("ak-tts-429", null, month))
                .thenThrow(new QuotaLedgerException("redis down"));
        try {
            service.admit(ENDPOINT, MODEL, person, false);
            fail("Expected 503 after infra error fallback");
        } catch (BellaException.ServiceUnavailableException e) {
            assertEquals(Integer.valueOf(503), e.getHttpCode());
        }
        assertEquals(1, circuitBreaker.getConsecutiveFailures());
        assertEquals(1.0d, registry.find(QuotaMetricsRecorder.METRIC_FREEZE_TOTAL)
                .tag("result", QuotaMetricsRecorder.RESULT_INFRA_ERROR).counter().count(), 0.0001d);
    }
}
