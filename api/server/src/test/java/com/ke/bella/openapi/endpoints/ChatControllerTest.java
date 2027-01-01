package com.ke.bella.openapi.endpoints;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;
import org.redisson.api.RedissonClient;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import com.ke.bella.openapi.EndpointContext;
import com.ke.bella.openapi.EndpointProcessData;
import com.ke.bella.openapi.apikey.ApikeyInfo;
import com.ke.bella.openapi.billing.quota.QuotaBillingProperties;
import com.ke.bella.openapi.billing.quota.QuotaCancelRequest;
import com.ke.bella.openapi.billing.quota.QuotaCancelResult;
import com.ke.bella.openapi.billing.quota.QuotaCircuitBreaker;
import com.ke.bella.openapi.billing.quota.QuotaEstimator;
import com.ke.bella.openapi.billing.quota.QuotaFallbackPolicy;
import com.ke.bella.openapi.billing.quota.QuotaFreezeRequest;
import com.ke.bella.openapi.billing.quota.QuotaFreezeResult;
import com.ke.bella.openapi.billing.quota.QuotaLedgerException;
import com.ke.bella.openapi.billing.quota.QuotaMetricsRecorder;
import com.ke.bella.openapi.billing.quota.QuotaMode;
import com.ke.bella.openapi.billing.quota.QuotaRouteResolver;
import com.ke.bella.openapi.billing.quota.RedisQuotaLedgerService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import com.ke.bella.openapi.common.EntityConstants;
import com.ke.bella.openapi.common.exception.BellaException;
import com.ke.bella.openapi.protocol.AdaptorManager;
import com.ke.bella.openapi.protocol.Callbacks;
import com.ke.bella.openapi.protocol.ChannelRouter;
import com.ke.bella.openapi.protocol.RouteAffinityKeyGenerator;
import com.ke.bella.openapi.protocol.completion.CompletionAdaptor;
import com.ke.bella.openapi.protocol.completion.CompletionProperty;
import com.ke.bella.openapi.protocol.completion.CompletionRequest;
import com.ke.bella.openapi.protocol.completion.CompletionResponse;
import com.ke.bella.openapi.protocol.completion.Message;
import com.ke.bella.openapi.protocol.limiter.LimiterManager;
import com.ke.bella.openapi.safety.ISafetyCheckService;
import com.ke.bella.openapi.script.LuaScriptExecutor;
import com.ke.bella.openapi.service.EndpointDataService;
import com.ke.bella.openapi.tables.pojos.ChannelDB;
import com.ke.bella.queue.QueueMode;

public class ChatControllerTest {
    private static final String ENDPOINT = "/v1/chat/completions";
    private static final String MODEL = "gpt-test";
    private static final String AFFINITY_KEY = "affinity-key";

    private ChatController controller;
    private RetryAdaptor adaptor;
    private TestChannelRouter router;
    private List<String> safetyContentTypes;

    @Before
    public void setUp() {
        controller = new ChatController();
        adaptor = new RetryAdaptor();
        router = new TestChannelRouter();
        safetyContentTypes = new ArrayList<>();
        AdaptorManager.getInstance().register(ENDPOINT, adaptor);

        ReflectionTestUtils.setField(controller, "router", router);
        ReflectionTestUtils.setField(controller, "routeAffinityKeyGenerator", new TestRouteAffinityKeyGenerator());
        ReflectionTestUtils.setField(controller, "adaptorManager", AdaptorManager.getInstance());
        ReflectionTestUtils.setField(controller, "limiterManager", new NoopLimiterManager());
        ReflectionTestUtils.setField(controller, "safetyCheckService",
                (ISafetyCheckService.IChatSafetyCheckService) (request, isMock) -> {
                    if(request != null && request.isRequest()) {
                        safetyContentTypes.add(contentType((CompletionRequest) request.getOriginalRequest()));
                    }
                    return null;
                });
        ReflectionTestUtils.setField(controller, "endpointDataService", new EndpointDataService());

        EndpointContext.setApikey(ApikeyInfo.builder().apikey("ak").code("ak-code").safetyLevel((byte) 40).build());
    }

    @After
    public void tearDown() {
        EndpointContext.clearAll();
    }

    @Test
    public void processCompletionRequest_retriesNextChannelWhenCompletionThrowsRateLimit() {
        ChannelDB rateLimited = channel("ch-rate-limited", "url-429-http");
        ChannelDB success = channel("ch-success", "url-success");
        success.setQueueName("disabled-queue");
        success.setQueueMode(QueueMode.NONE.getCode().byteValue());
        CompletionRequest request = CompletionRequest.builder().model(MODEL).build();
        router.channels = Arrays.asList(rateLimited, success);

        CompletionResponse response = ReflectionTestUtils.invokeMethod(controller, "processCompletionRequest", ENDPOINT, MODEL, request);

        assertNotNull(response);
        assertEquals("url-success", response.getId());
        assertEquals(Arrays.asList("url-429-http", "url-success"), adaptor.completionUrls);
        assertEquals(AFFINITY_KEY, router.cachedAffinityKey);
        assertEquals(success, router.cachedChannel);
    }

    @Test
    public void processCompletionRequest_retriesNextChannelWhenStreamCompletionThrowsRateLimit() {
        ChannelDB rateLimited = channel("ch-rate-limited", "url-429-stream");
        ChannelDB success = channel("ch-success", "url-success-stream");
        CompletionRequest request = CompletionRequest.builder().model(MODEL).stream(true).build();
        router.channels = Arrays.asList(rateLimited, success);

        SseEmitter response = ReflectionTestUtils.invokeMethod(controller, "processCompletionRequest", ENDPOINT, MODEL, request);

        assertNotNull(response);
        assertEquals(Arrays.asList("url-429-stream", "url-success-stream"), adaptor.streamUrls);
        assertEquals(AFFINITY_KEY, router.cachedAffinityKey);
        assertEquals(success, router.cachedChannel);
    }

    @Test
    public void processCompletionRequest_replacesInputBlocksBeforeNonStreamAdaptorWithoutReorderingSafetyCheck() {
        ChannelDB success = replacementChannel("ch-success", "url-success");
        CompletionRequest request = completionRequest(false);
        router.channels = Arrays.asList(success);

        ReflectionTestUtils.invokeMethod(controller, "processCompletionRequest", ENDPOINT, MODEL, request);

        CompletionRequest processed = adaptor.requests.get(0);
        assertEquals("custom image replacement", contentText(processed));
        assertEquals("image", safetyContentTypes.get(0));
    }

    @Test
    public void processCompletionRequest_replacesInputBlocksBeforeStreamAdaptorWithoutReorderingSafetyCheck() {
        ChannelDB success = replacementChannel("ch-success", "url-success-stream");
        CompletionRequest request = completionRequest(true);
        router.channels = Arrays.asList(success);

        ReflectionTestUtils.invokeMethod(controller, "processCompletionRequest", ENDPOINT, MODEL, request);

        CompletionRequest processed = adaptor.requests.get(0);
        assertEquals("custom image replacement", contentText(processed));
        assertEquals("image", safetyContentTypes.get(0));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void processCompletionRequest_preservesExtensionMaps() {
        ChannelDB success = channel("ch-success", "url-success");
        CompletionRequest request = CompletionRequest.builder().model(MODEL).build();
        Map<String, Object> chatTemplateKwargs = new HashMap<>();
        chatTemplateKwargs.put("temperature_scale", 0.8);
        Map<String, Object> extraBody = new HashMap<>();
        extraBody.put("custom_parameter", "custom-value");
        extraBody.put("chat_template_kwargs", chatTemplateKwargs);
        Map<String, Object> realExtraBody = new HashMap<>();
        realExtraBody.put("nested", new HashMap<>(chatTemplateKwargs));
        request.setExtra_body(extraBody);
        request.setRealExtraBody(realExtraBody);
        router.channels = Arrays.asList(success);

        ReflectionTestUtils.invokeMethod(controller, "processCompletionRequest", ENDPOINT, MODEL, request);

        CompletionRequest captured = adaptor.requests.get(0);
        assertEquals("custom-value", captured.getExtra_body().get("custom_parameter"));
        assertEquals(0.8, ((Map<String, Object>) captured.getExtra_body().get("chat_template_kwargs")).get("temperature_scale"));
        assertEquals(0.8,
                ((Map<String, Object>) ((Map<String, Object>) captured.getRealExtraBody()).get("nested")).get("temperature_scale"));
        assertNotSame(extraBody, captured.getExtra_body());
        assertNotSame(chatTemplateKwargs, captured.getExtra_body().get("chat_template_kwargs"));
        assertNotSame(realExtraBody, captured.getRealExtraBody());
    }

    @Test
    public void processCompletionRequest_mockDoesNotCacheAffinity() {
        ChannelDB mock = channel("ch-mock", "url-mock");
        CompletionRequest request = CompletionRequest.builder().model(MODEL).build();
        router.channels = Arrays.asList(mock);
        EndpointContext.getProcessData().setMock(true);

        CompletionResponse response = ReflectionTestUtils.invokeMethod(controller, "processCompletionRequest", ENDPOINT, MODEL, request);

        assertNotNull(response);
        assertEquals("url-mock", response.getId());
        assertEquals(null, router.cachedAffinityKey);
        assertEquals(null, router.cachedChannel);
    }

    @Test
    public void processCompletionRequest_offModeAndMockSkipQuotaFreeze() {
        RecordingQuotaLedgerService ledger = wireQuota(QuotaMode.OFF);
        ChannelDB ch = billableChannel("ch-paid", "url-success", "1.0", "2.0");
        CompletionRequest request = textRequest(false, 200);
        router.channels = Collections.singletonList(ch);

        ReflectionTestUtils.invokeMethod(controller, "processCompletionRequest", ENDPOINT, MODEL, request);
        assertEquals(0, ledger.freezeRequests.size());
        assertFalse(EndpointContext.getProcessData().isQuotaFrozen());

        // ENFORCE 下 mock 请求也必须跳过 FREEZE（避免 EndpointLogger 忽略 mock 导致冻结泄漏）
        wireQuota(QuotaMode.ENFORCE);
        EndpointContext.getProcessData().setMock(true);
        ReflectionTestUtils.invokeMethod(controller, "processCompletionRequest", ENDPOINT, MODEL, request);
        assertEquals(0, ledger.freezeRequests.size());
        assertFalse(EndpointContext.getProcessData().isQuotaFrozen());
    }

    @Test
    public void processCompletionRequest_enforceInsufficientQuotaThrows429WithoutCallingUpstream() {
        RecordingQuotaLedgerService ledger = wireQuota(QuotaMode.ENFORCE);
        ledger.nextFreezeResult = QuotaFreezeResult.builder()
                .status(QuotaFreezeResult.Status.REJECT_CHILD_QUOTA)
                .currentUsedMicroCents(99_000_000L)
                .currentFrozenMicroCents(1_000_000L)
                .build();
        ChannelDB ch = billableChannel("ch-paid", "url-success", "1.0", "2.0");
        router.channels = Collections.singletonList(ch);

        try {
            ReflectionTestUtils.invokeMethod(controller, "processCompletionRequest", ENDPOINT, MODEL, textRequest(false, 200));
            fail("Expected 429 RateLimitException when ENFORCE freeze rejects");
        } catch (BellaException.RateLimitException e) {
            assertEquals(Integer.valueOf(429), e.getHttpCode());
        }

        assertEquals(1, ledger.freezeRequests.size());
        assertEquals(0, ledger.cancelRequests.size());
        assertEquals(0, adaptor.completionUrls.size());
        assertFalse(EndpointContext.getProcessData().isQuotaFrozen());
        assertEquals(EndpointProcessData.FailureStage.ADMISSION, EndpointContext.getProcessData().getFailureStage());
        assertEquals(EndpointProcessData.CostExpectation.NOT_APPLICABLE, EndpointContext.getProcessData().getCostExpectation());
    }

    @Test
    public void processCompletionRequest_shadowRejectOrInfraErrorNeverBlocksAndStreamUses35MinExpire() {
        RecordingQuotaLedgerService ledger = wireQuota(QuotaMode.SHADOW);
        ledger.nextFreezeResult = QuotaFreezeResult.builder()
                .status(QuotaFreezeResult.Status.REJECT_CHILD_QUOTA)
                .currentUsedMicroCents(100_000_000L)
                .build();
        ChannelDB ch = billableChannel("ch-paid", "url-success", "1.0", "2.0");
        router.channels = Collections.singletonList(ch);

        // SHADOW 额度不足绝不拦请求，也不标记 quotaFrozen
        CompletionResponse resp = ReflectionTestUtils.invokeMethod(controller, "processCompletionRequest", ENDPOINT, MODEL, textRequest(false, 200));
        assertNotNull(resp);
        assertEquals(1, ledger.freezeRequests.size());
        assertFalse(EndpointContext.getProcessData().isQuotaFrozen());

        // SHADOW Redis 基础设施异常也绝不拦请求
        EndpointContext.clearAll();
        EndpointContext.setApikey(quotaApikey("ak-code", null, new BigDecimal("100"), null));
        EndpointContext.getProcessData().setRequestId("req-shadow-err");
        ledger.freezeException = new QuotaLedgerException("redis timeout");
        CompletionResponse resp2 = ReflectionTestUtils.invokeMethod(controller, "processCompletionRequest", ENDPOINT, MODEL, textRequest(false, 200));
        assertNotNull(resp2);
        assertFalse(EndpointContext.getProcessData().isQuotaFrozen());

        // SHADOW 流式冻结正常通过时，TTL 为 35 分钟、quotaFreezeMode="SHADOW"
        EndpointContext.clearAll();
        EndpointContext.setApikey(quotaApikey("ak-code", null, new BigDecimal("100"), null));
        EndpointContext.getProcessData().setRequestId("req-shadow-stream");
        ledger.freezeException = null;
        ledger.nextFreezeResult = null;
        long beforeMs = System.currentTimeMillis();
        SseEmitter sse = ReflectionTestUtils.invokeMethod(controller, "processCompletionRequest", ENDPOINT, MODEL, textRequest(true, 200));
        assertNotNull(sse);
        QuotaFreezeRequest lastReq = ledger.freezeRequests.get(ledger.freezeRequests.size() - 1);
        long deltaMs = lastReq.getExpireAtMs() - beforeMs;
        assertTrue("Stream expireAt should be ~35min, got deltaMs=" + deltaMs,
                deltaMs >= 34L * 60 * 1000 && deltaMs <= 36L * 60 * 1000);
        assertTrue(EndpointContext.getProcessData().isQuotaFrozen());
        assertEquals("SHADOW", EndpointContext.getProcessData().getQuotaFreezeMode());
    }

    @Test
    public void processCompletionRequest_enforceFreezeOnceAcross429Failover() {
        RecordingQuotaLedgerService ledger = wireQuota(QuotaMode.ENFORCE);
        ChannelDB expensive429 = billableChannel("ch-expensive-429", "url-429-http", "5.0", "10.0");
        ChannelDB cheapOk = billableChannel("ch-cheap-ok", "url-success", "1.0", "2.0");
        CompletionRequest request = textRequest(false, 200);
        router.channels = Arrays.asList(expensive429, cheapOk);

        QuotaEstimator verifier = new QuotaEstimator(new QuotaBillingProperties());
        long expectedMaxFrozen = verifier.estimateMaxFrozenMicroCents(request, MODEL, Collections.singletonList(expensive429));
        long cheapFrozen = verifier.estimateMaxFrozenMicroCents(request, MODEL, Collections.singletonList(cheapOk));
        assertTrue(expectedMaxFrozen > cheapFrozen);

        long beforeMs = System.currentTimeMillis();
        CompletionResponse response = ReflectionTestUtils.invokeMethod(controller, "processCompletionRequest", ENDPOINT, MODEL, request);

        assertNotNull(response);
        assertEquals("url-success", response.getId());
        assertEquals(Arrays.asList("url-429-http", "url-success"), adaptor.completionUrls);
        assertEquals(1, ledger.freezeRequests.size());
        assertEquals(0, ledger.cancelRequests.size());

        QuotaFreezeRequest freezeReq = ledger.freezeRequests.get(0);
        assertEquals(expectedMaxFrozen, freezeReq.getFrozenMicroCents());
        long deltaMs = freezeReq.getExpireAtMs() - beforeMs;
        assertTrue("Non-stream expireAt should be ~5min, got deltaMs=" + deltaMs,
                deltaMs >= 4L * 60 * 1000 && deltaMs <= 6L * 60 * 1000);

        EndpointProcessData processData = EndpointContext.getProcessData();
        assertTrue(processData.isQuotaFrozen());
        assertFalse(processData.isQuotaCancelled());
        assertEquals("ENFORCE", processData.getQuotaFreezeMode());
        assertNotNull(processData.getQuotaEstimatedInputTokens());
        assertTrue(processData.getQuotaEstimatedInputTokens() > 0);
        assertTrue(processData.isQuotaUpstreamSucceeded());
        assertSame(response.getUsage(), processData.getQuotaUpstreamUsage());
    }

    @Test
    public void processCompletionRequest_enforceAllChannels429AndPreSafetyBlockCancelOnce() {
        // Case A: 全渠道均返回 429 耗尽 -> 抛 429，freeze=1 次，cancel=1 次，quotaCancelled=true
        RecordingQuotaLedgerService ledgerA = wireQuota(QuotaMode.ENFORCE);
        ChannelDB rateLimited1 = billableChannel("ch-429-1", "url-429-http", "2.0", "4.0");
        ChannelDB rateLimited2 = billableChannel("ch-429-2", "url-429-http", "1.0", "2.0");
        router.channels = Arrays.asList(rateLimited1, rateLimited2);

        try {
            ReflectionTestUtils.invokeMethod(controller, "processCompletionRequest", ENDPOINT, MODEL, textRequest(false, 200));
            fail("Expected 429 BellaException when all channels are rate limited");
        } catch (BellaException e) {
            assertEquals(Integer.valueOf(429), e.getHttpCode());
        }

        assertEquals(1, ledgerA.freezeRequests.size());
        assertEquals(1, ledgerA.cancelRequests.size());
        assertFalse(ledgerA.cancelRequests.get(0).isZombie());
        assertTrue(EndpointContext.getProcessData().isQuotaCancelled());
        assertFalse(EndpointContext.getProcessData().isQuotaUpstreamSucceeded());

        // Case B: 请求前 safetyCheck(request) 抛 SafetyCheckException -> 抛 400，freeze=1 次，cancel=1 次，quotaCancelled=true
        EndpointContext.clearAll();
        adaptor.completionUrls.clear();
        RecordingQuotaLedgerService ledgerB = wireQuota(QuotaMode.ENFORCE);
        ChannelDB syncSafetyChannel = billableChannel("ch-sync-safety", "url-success", "1.0", "2.0");
        syncSafetyChannel.setChannelInfo("{\"safetyCheckMode\":\"sync\"}");
        router.channels = Collections.singletonList(syncSafetyChannel);
        ReflectionTestUtils.setField(controller, "safetyCheckService",
                (ISafetyCheckService.IChatSafetyCheckService) (req, isMock) -> {
                    if(req != null && req.isRequest()) {
                        throw new BellaException.SafetyCheckException(Collections.singletonMap("msg", "input blocked"));
                    }
                    return null;
                });

        try {
            ReflectionTestUtils.invokeMethod(controller, "processCompletionRequest", ENDPOINT, MODEL, textRequest(false, 200));
            fail("Expected SafetyCheckException when pre-upstream safetyCheck blocks");
        } catch (BellaException.SafetyCheckException e) {
            assertEquals(Integer.valueOf(400), e.getHttpCode());
        }

        assertEquals(1, ledgerB.freezeRequests.size());
        assertEquals(1, ledgerB.cancelRequests.size());
        assertFalse(ledgerB.cancelRequests.get(0).isZombie());
        assertEquals(0, adaptor.completionUrls.size());
        assertTrue(EndpointContext.getProcessData().isQuotaCancelled());
        assertFalse(EndpointContext.getProcessData().isQuotaUpstreamSucceeded());
    }

    @Test
    public void processCompletionRequest_enforcePostResponseSafetyBlockDoesNotCancelAndPreservesUsage() {
        RecordingQuotaLedgerService ledger = wireQuota(QuotaMode.ENFORCE);
        ChannelDB syncSafetyChannel = billableChannel("ch-post-safety", "url-success", "1.0", "2.0");
        syncSafetyChannel.setChannelInfo("{\"safetyCheckMode\":\"sync\"}");
        router.channels = Collections.singletonList(syncSafetyChannel);
        ReflectionTestUtils.setField(controller, "safetyCheckService",
                (ISafetyCheckService.IChatSafetyCheckService) (req, isMock) -> {
                    if(req != null && !req.isRequest()) {
                        throw new BellaException.SafetyCheckException(Collections.singletonMap("msg", "output blocked"));
                    }
                    return null;
                });

        try {
            ReflectionTestUtils.invokeMethod(controller, "processCompletionRequest", ENDPOINT, MODEL, textRequest(false, 200));
            fail("Expected SafetyCheckException when post-response safetyCheck blocks");
        } catch (BellaException.SafetyCheckException e) {
            assertEquals(Integer.valueOf(400), e.getHttpCode());
        }

        assertEquals(1, ledger.freezeRequests.size());
        assertEquals(0, ledger.cancelRequests.size());
        assertEquals(Collections.singletonList("url-success"), adaptor.completionUrls);

        EndpointProcessData processData = EndpointContext.getProcessData();
        assertTrue(processData.isQuotaFrozen());
        assertFalse(processData.isQuotaCancelled());
        assertTrue(processData.isQuotaUpstreamSucceeded());
        assertTrue(processData.getQuotaUpstreamUsage() instanceof CompletionResponse.TokenUsage);
        CompletionResponse.TokenUsage usage = (CompletionResponse.TokenUsage) processData.getQuotaUpstreamUsage();
        assertEquals(12, usage.getPrompt_tokens());
        assertEquals(8, usage.getCompletion_tokens());
        assertEquals(20, usage.getTotal_tokens());
    }

    @Test
    public void enforceFreezeCircuitOpenFailsClosed503ForPersonAndFailOpenForOrg() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        RecordingQuotaLedgerService ledger = wireQuotaWithResilience(QuotaMode.ENFORCE, registry);
        QuotaCircuitBreaker cb = (QuotaCircuitBreaker) ReflectionTestUtils.getField(controller, "quotaCircuitBreaker");
        for (int i = 0; i < 20; i++) {
            cb.recordInfraFailure(cb.tryAcquire());
        }
        assertEquals(QuotaCircuitBreaker.State.OPEN, cb.getState());
        router.channels = Collections.singletonList(billableChannel("ch-ok", "url-success", "1.0", "2.0"));

        // person AK -> 503，完全跳过 Redis
        EndpointContext.setApikey(ApikeyInfo.builder()
                .apikey("ak").code("ak-person").ownerType(EntityConstants.PERSON)
                .monthQuota(new BigDecimal("200.00")).safetyLevel((byte) 40).build());
        EndpointContext.getProcessData().setRequestId("req-cb-person");
        try {
            ReflectionTestUtils.invokeMethod(controller, "processCompletionRequest", ENDPOINT, MODEL, textRequest(false, 200));
            fail("Expected 503 for person AK when circuit breaker is OPEN");
        } catch (BellaException.ServiceUnavailableException e) {
            assertEquals(Integer.valueOf(503), e.getHttpCode());
        }
        assertEquals(0, ledger.freezeRequests.size());
        assertEquals(1.0d, registry.find(QuotaMetricsRecorder.METRIC_FREEZE_TOTAL)
                .tag("result", QuotaMetricsRecorder.RESULT_FALLBACK_CLOSED).counter().count(), 0.0001d);

        // org AK -> Fail-Open 放行，完全跳过 Redis，置 quotaFallbackOpen=true
        EndpointContext.clearAll();
        EndpointContext.setApikey(ApikeyInfo.builder()
                .apikey("ak").code("ak-org").ownerType(EntityConstants.ORG)
                .monthQuota(new BigDecimal("1000.00")).safetyLevel((byte) 40).build());
        EndpointContext.getProcessData().setRequestId("req-cb-org");
        CompletionResponse resp = ReflectionTestUtils.invokeMethod(controller, "processCompletionRequest", ENDPOINT, MODEL, textRequest(false, 200));
        assertNotNull(resp);
        assertEquals(0, ledger.freezeRequests.size());
        assertTrue(EndpointContext.getProcessData().isQuotaFallbackOpen());
        assertEquals(1.0d, registry.find(QuotaMetricsRecorder.METRIC_FREEZE_TOTAL)
                .tag("result", QuotaMetricsRecorder.RESULT_FALLBACK_OPEN).counter().count(), 0.0001d);
    }

    @Test
    public void enforceFreezeSkipsWhenAlreadyMarkedFallbackOpenByInterceptor() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        RecordingQuotaLedgerService ledger = wireQuotaWithResilience(QuotaMode.ENFORCE, registry);
        router.channels = Collections.singletonList(billableChannel("ch-ok", "url-success", "1.0", "2.0"));
        EndpointContext.setApikey(ApikeyInfo.builder()
                .apikey("ak").code("ak-org-marked").ownerType(EntityConstants.ORG)
                .monthQuota(new BigDecimal("1000.00")).safetyLevel((byte) 40).build());
        EndpointContext.getProcessData().setRequestId("req-cb-marked");
        EndpointContext.getProcessData().setQuotaFallbackOpen(true);

        CompletionResponse resp = ReflectionTestUtils.invokeMethod(controller, "processCompletionRequest", ENDPOINT, MODEL, textRequest(false, 200));
        assertNotNull(resp);
        assertEquals(0, ledger.freezeRequests.size());
        assertTrue(EndpointContext.getProcessData().isQuotaFallbackOpen());
    }

    @Test
    public void enforceFreezeBusiness429RecordsSuccessAndNeverTripsCircuitBreaker() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        RecordingQuotaLedgerService ledger = wireQuotaWithResilience(QuotaMode.ENFORCE, registry);
        QuotaCircuitBreaker cb = (QuotaCircuitBreaker) ReflectionTestUtils.getField(controller, "quotaCircuitBreaker");
        ledger.nextFreezeResult = QuotaFreezeResult.builder()
                .status(QuotaFreezeResult.Status.REJECT_CHILD_QUOTA)
                .currentUsedMicroCents(100_000L)
                .currentFrozenMicroCents(0L)
                .build();
        router.channels = Collections.singletonList(billableChannel("ch-ok", "url-success", "1.0", "2.0"));

        for (int i = 0; i < 25; i++) {
            try {
                ReflectionTestUtils.invokeMethod(controller, "processCompletionRequest", ENDPOINT, MODEL, textRequest(false, 200));
                fail("Expected 429 on quota rejection");
            } catch (BellaException.RateLimitException e) {
                assertEquals(Integer.valueOf(429), e.getHttpCode());
            }
        }
        assertEquals(QuotaCircuitBreaker.State.CLOSED, cb.getState());
        assertEquals(0, cb.getConsecutiveFailures());
        assertEquals(25.0d, registry.find(QuotaMetricsRecorder.METRIC_FREEZE_TOTAL)
                .tag("result", QuotaMetricsRecorder.RESULT_INSUFFICIENT).counter().count(), 0.0001d);
    }

    @Test
    public void enforceFreezeInfraExceptionTripsCircuitAndDegrades() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        RecordingQuotaLedgerService ledger = wireQuotaWithResilience(QuotaMode.ENFORCE, registry);
        QuotaCircuitBreaker cb = (QuotaCircuitBreaker) ReflectionTestUtils.getField(controller, "quotaCircuitBreaker");
        ledger.freezeException = new QuotaLedgerException("redis timeout");
        router.channels = Collections.singletonList(billableChannel("ch-ok", "url-success", "1.0", "2.0"));
        EndpointContext.setApikey(ApikeyInfo.builder()
                .apikey("ak").code("ak-person-err").ownerType(EntityConstants.PERSON)
                .monthQuota(new BigDecimal("100.00")).safetyLevel((byte) 40).build());
        EndpointContext.getProcessData().setRequestId("req-cb-err");

        try {
            ReflectionTestUtils.invokeMethod(controller, "processCompletionRequest", ENDPOINT, MODEL, textRequest(false, 200));
            fail("Expected 503 after infra error fallback");
        } catch (BellaException.ServiceUnavailableException e) {
            assertEquals(Integer.valueOf(503), e.getHttpCode());
        }
        assertEquals(1, cb.getConsecutiveFailures());
        assertEquals(1.0d, registry.find(QuotaMetricsRecorder.METRIC_FREEZE_TOTAL)
                .tag("result", QuotaMetricsRecorder.RESULT_INFRA_ERROR).counter().count(), 0.0001d);
    }

    @Test
    public void shadowFreezeInfraExceptionNeverReturns503AndRecordsInfraError() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        RecordingQuotaLedgerService ledger = wireQuotaWithResilience(QuotaMode.SHADOW, registry);
        QuotaCircuitBreaker cb = (QuotaCircuitBreaker) ReflectionTestUtils.getField(controller, "quotaCircuitBreaker");
        ledger.freezeException = new QuotaLedgerException("shadow redis down");
        router.channels = Collections.singletonList(billableChannel("ch-ok", "url-success", "1.0", "2.0"));

        CompletionResponse resp = ReflectionTestUtils.invokeMethod(controller, "processCompletionRequest", ENDPOINT, MODEL, textRequest(false, 200));
        assertNotNull(resp);
        assertEquals("url-success", resp.getId());
        assertEquals(1, cb.getConsecutiveFailures());
        assertEquals(1.0d, registry.find(QuotaMetricsRecorder.METRIC_FREEZE_TOTAL)
                .tag("result", QuotaMetricsRecorder.RESULT_INFRA_ERROR).counter().count(), 0.0001d);
    }

    private RecordingQuotaLedgerService wireQuotaWithResilience(QuotaMode mode, SimpleMeterRegistry registry) {
        RecordingQuotaLedgerService ledger = wireQuota(mode);
        QuotaBillingProperties properties = (QuotaBillingProperties) ReflectionTestUtils.getField(controller, "quotaBillingProperties");
        QuotaCircuitBreaker cb = new QuotaCircuitBreaker(properties);
        QuotaMetricsRecorder recorder = new QuotaMetricsRecorder(registry, cb);
        QuotaFallbackPolicy policy = new QuotaFallbackPolicy(properties, recorder);
        ReflectionTestUtils.setField(controller, "quotaCircuitBreaker", cb);
        ReflectionTestUtils.setField(controller, "quotaFallbackPolicy", policy);
        ReflectionTestUtils.setField(controller, "quotaMetricsRecorder", recorder);
        return ledger;
    }

    private RecordingQuotaLedgerService wireQuota(QuotaMode mode) {
        QuotaBillingProperties properties = new QuotaBillingProperties();
        properties.setMode(mode);
        properties.setGrayPercent(100);
        properties.setShardCount(64);
        QuotaRouteResolver resolver = new QuotaRouteResolver(properties);
        QuotaEstimator estimator = new QuotaEstimator(properties);
        RecordingQuotaLedgerService ledger = new RecordingQuotaLedgerService();

        ReflectionTestUtils.setField(controller, "quotaRouteResolver", resolver);
        ReflectionTestUtils.setField(controller, "quotaEstimator", estimator);
        ReflectionTestUtils.setField(controller, "redisQuotaLedgerService", ledger);
        ReflectionTestUtils.setField(controller, "quotaBillingProperties", properties);

        EndpointContext.setApikey(quotaApikey("ak-code", null, new BigDecimal("100"), null));
        EndpointContext.getProcessData().setRequestId("req-quota-test-1");
        return ledger;
    }

    private ApikeyInfo quotaApikey(String code, String parentCode, BigDecimal monthQuota, BigDecimal parentQuota) {
        ApikeyInfo parent = parentCode == null ? null : ApikeyInfo.builder()
                .code(parentCode)
                .monthQuota(parentQuota)
                .build();
        return ApikeyInfo.builder()
                .apikey("ak")
                .code(code)
                .parentCode(parentCode)
                .parentInfo(parent)
                .monthQuota(monthQuota)
                .safetyLevel((byte) 40)
                .build();
    }

    private ChannelDB billableChannel(String channelCode, String url, String inputPrice, String outputPrice) {
        ChannelDB ch = channel(channelCode, url);
        ch.setBillingEnabled((byte) 1);
        ch.setPriceInfo("{\"unit\":\"分/千token\",\"batchDiscount\":1.0,\"supplierDiscount\":1.0,\"tiers\":["
                + "{\"inputRangePrice\":{\"minToken\":0,\"maxToken\":2147483647,"
                + "\"input\":" + inputPrice + ",\"output\":" + outputPrice + "}}]}");
        return ch;
    }

    private CompletionRequest textRequest(boolean stream, int maxTokens) {
        return CompletionRequest.builder()
                .model(MODEL)
                .stream(stream)
                .max_tokens(maxTokens)
                .messages(Collections.singletonList(Message.builder().role("user").content("hello quota billing").build()))
                .build();
    }

    private static class RecordingQuotaLedgerService extends RedisQuotaLedgerService {
        private final List<QuotaFreezeRequest> freezeRequests = new ArrayList<>();
        private final List<QuotaCancelRequest> cancelRequests = new ArrayList<>();
        private QuotaFreezeResult nextFreezeResult;
        private RuntimeException freezeException;

        RecordingQuotaLedgerService() {
            super(Mockito.mock(RedissonClient.class), Mockito.mock(LuaScriptExecutor.class), (ak, month) -> BigDecimal.ZERO);
        }

        @Override
        public QuotaFreezeResult freeze(QuotaFreezeRequest request) {
            freezeRequests.add(request);
            if(freezeException != null) {
                throw freezeException;
            }
            if(nextFreezeResult != null) {
                return nextFreezeResult;
            }
            return QuotaFreezeResult.builder()
                    .status(QuotaFreezeResult.Status.OK)
                    .frozenMicroCents(request.getFrozenMicroCents())
                    .build();
        }

        @Override
        public QuotaCancelResult cancel(QuotaCancelRequest request) {
            cancelRequests.add(request);
            return QuotaCancelResult.builder()
                    .status(QuotaCancelResult.Status.OK)
                    .detail("CANCELLED")
                    .build();
        }
    }

    private ChannelDB channel(String channelCode, String url) {
        ChannelDB channel = new ChannelDB();
        channel.setChannelCode(channelCode);
        channel.setUrl(url);
        channel.setProtocol(RetryAdaptor.class.getSimpleName());
        channel.setVisibility(EntityConstants.PUBLIC);
        channel.setChannelInfo("{\"safetyCheckMode\":\"skip\"}");
        return channel;
    }

    private ChannelDB replacementChannel(String channelCode, String url) {
        ChannelDB channel = channel(channelCode, url);
        channel.setChannelInfo("{\"safetyCheckMode\":\"sync\",\"inputReplacementEnabled\":true,"
                + "\"inputReplacementTexts\":{\"image\":\"custom image replacement\"}}");
        return channel;
    }

    private CompletionRequest completionRequest(boolean stream) {
        Map<String, Object> image = new HashMap<>();
        image.put("type", "image");
        image.put("source", "raw-image-data");
        return CompletionRequest.builder()
                .model(MODEL)
                .stream(stream)
                .messages(Arrays.asList(com.ke.bella.openapi.protocol.completion.Message.builder()
                        .role("user")
                        .content(Arrays.asList(image))
                        .build()))
                .build();
    }

    @SuppressWarnings("unchecked")
    private String contentText(CompletionRequest request) {
        List<Map<String, Object>> content = (List<Map<String, Object>>) request.getMessages().get(0).getContent();
        return String.valueOf(content.get(0).get("text"));
    }

    @SuppressWarnings("unchecked")
    private String contentType(CompletionRequest request) {
        List<Map<String, Object>> content = (List<Map<String, Object>>) request.getMessages().get(0).getContent();
        return String.valueOf(content.get(0).get("type"));
    }

    private static class TestChannelRouter extends ChannelRouter {
        private List<ChannelDB> channels;
        private String cachedAffinityKey;
        private ChannelDB cachedChannel;

        @Override
        public List<ChannelDB> routeCandidates(String endpoint, String model, ApikeyInfo apikeyInfo, boolean isMock, boolean isDirectMode,
                String affinityKey) {
            assertEquals(ENDPOINT, endpoint);
            assertEquals(MODEL, model);
            assertEquals(AFFINITY_KEY, affinityKey);
            return channels;
        }

        @Override
        public void setCachedAffinityChannel(String affinityKey, ChannelDB channel) {
            this.cachedAffinityKey = affinityKey;
            this.cachedChannel = channel;
        }
    }

    private static class TestRouteAffinityKeyGenerator extends RouteAffinityKeyGenerator {
        @Override
        public String forChat(String endpoint, String model, CompletionRequest request) {
            assertEquals(ENDPOINT, endpoint);
            assertEquals(MODEL, model);
            return AFFINITY_KEY;
        }
    }

    private static class NoopLimiterManager extends LimiterManager {
        @Override
        public void incrementConcurrentCount(String akCode, String entityCode) {
        }
    }

    private static class RetryAdaptor implements CompletionAdaptor<CompletionProperty> {
        private final List<String> completionUrls = new ArrayList<>();
        private final List<String> streamUrls = new ArrayList<>();
        private final List<CompletionRequest> requests = new ArrayList<>();

        @Override
        public CompletionResponse completion(CompletionRequest request, String url, CompletionProperty property) {
            requests.add(request);
            completionUrls.add(url);
            if("url-429-http".equals(url)) {
                throw new BellaException.ChannelException(429, "");
            }
            CompletionResponse response = new CompletionResponse();
            response.setId(url);
            response.setChoices(Collections.singletonList(CompletionResponse.assistantMessageChoice(null, "mock answer")));
            response.setUsage(CompletionResponse.TokenUsage.builder()
                    .prompt_tokens(12)
                    .completion_tokens(8)
                    .total_tokens(20)
                    .build());
            return response;
        }

        @Override
        public void streamCompletion(CompletionRequest request, String url, CompletionProperty property,
                Callbacks.StreamCompletionCallback callback) {
            requests.add(request);
            streamUrls.add(url);
            if("url-429-stream".equals(url)) {
                throw new BellaException.RateLimitException("busy");
            }
        }

        @Override
        public String endpoint() {
            return ENDPOINT;
        }

        @Override
        public String getDescription() {
            return "retry test adaptor";
        }

        @Override
        public Class<?> getPropertyClass() {
            return CompletionProperty.class;
        }
    }
}
