package com.ke.bella.openapi.billing.quota;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyByte;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import org.junit.Before;
import org.junit.Test;
import org.redisson.api.RedissonClient;

import com.ke.bella.openapi.EndpointProcessData;
import com.ke.bella.openapi.db.repo.QuotaReconcileDiffRepo;
import com.ke.bella.openapi.protocol.OpenapiResponse;
import com.ke.bella.openapi.protocol.completion.CompletionLogHandler;
import com.ke.bella.openapi.protocol.completion.CompletionRequest;
import com.ke.bella.openapi.protocol.completion.CompletionResponse;
import com.ke.bella.openapi.protocol.completion.Message;
import com.ke.bella.openapi.protocol.embedding.EmbeddingResponse;
import com.ke.bella.openapi.script.LuaScriptExecutor;

/**
 * {@link QuotaSettlementService} 单元测试（覆盖 4 终态分流、断流粗估、回滚期在途保护、SHADOW 隔离与对账告警）。
 */
public class QuotaSettlementServiceTest {

    private static final String CHAT_PRICE_INFO =
            "{\"unit\":\"分/千token\",\"batchDiscount\":1.0,\"supplierDiscount\":1.0,\"tiers\":["
                    + "{\"inputRangePrice\":{\"minToken\":0,\"maxToken\":2147483647,\"input\":1.0,\"output\":2.0}}]}";

    private static final String EMBEDDING_PRICE_INFO = "{\"input\":0.5}";

    private QuotaBillingProperties properties;
    private QuotaRouteResolver routeResolver;
    private QuotaEstimator estimator;
    private RecordingLedgerService ledgerService;
    private QuotaReconcileDiffRepo reconcileDiffRepo;
    private QuotaSettlementService settlementService;

    @Before
    public void setUp() {
        properties = new QuotaBillingProperties();
        properties.setMode(QuotaMode.ENFORCE);
        properties.setGrayPercent(100);
        properties.setShardCount(64);
        routeResolver = new QuotaRouteResolver(properties);
        estimator = new QuotaEstimator(properties);
        ledgerService = new RecordingLedgerService();
        reconcileDiffRepo = mock(QuotaReconcileDiffRepo.class);
        settlementService = new QuotaSettlementService(
                routeResolver, estimator, ledgerService, reconcileDiffRepo, properties, endpoint -> null);
    }

    @Test
    public void settle_offModeAndUnfrozenIsNoOp() {
        properties.setMode(QuotaMode.OFF);
        EndpointProcessData data = baseChatProcessData("req-off-1", false);
        data.setResponse(successChatResponse(1000, 500));

        settlementService.settle(data);

        assertEquals(0, ledgerService.commitRequests.size());
        assertEquals(0, ledgerService.cancelRequests.size());
        assertEquals(0, ledgerService.directCommitRequests.size());
        assertFalse(data.isQuotaSettled());
        assertNull(data.getCost());
    }

    @Test
    public void settle_enforceBillingSkippedCancelsEvenWhenUpstreamReturnedUsage() {
        EndpointProcessData data = baseChatProcessData("req-private-free-1", true);
        data.setBillingSkipped(true);
        data.setResponse(successChatResponse(1000, 500));

        settlementService.settle(data);

        assertEquals(0, ledgerService.commitRequests.size());
        assertEquals(1, ledgerService.cancelRequests.size());
        assertTrue(data.isQuotaCancelled());
        assertTrue(data.isQuotaSettled());
        assertEquals(0, BigDecimal.ZERO.compareTo(data.getCost()));
        assertNull(data.getCostDetails());
    }

    @Test
    public void settle_enforceUpstreamUsageCommitsAndWritesReconcileAlertOnLateOrOrphanCommit() {
        ledgerService.nextCommitStatus = QuotaCommitResult.Status.LATE_COMMITTED;
        EndpointProcessData data = baseChatProcessData("req-late-1", true);
        CompletionResponse resp = successChatResponse(1000, 500);
        data.setResponse(resp);
        data.setUsage(resp.getUsage());

        settlementService.settle(data);

        // 1000 * 1/1000 + 500 * 2/1000 = 2.0 分 = 20000 微厘
        assertEquals(1, ledgerService.commitRequests.size());
        QuotaCommitRequest commitReq = ledgerService.commitRequests.get(0);
        assertEquals(20_000L, commitReq.getActualMicroCents());
        assertEquals(QuotaSettlementService.BILLING_SOURCE_UPSTREAM_USAGE, commitReq.getBillingSource());
        assertEquals("/v1/chat/completions", commitReq.getEndpoint());
        assertEquals("mock-gpt-4o", commitReq.getModel());
        assertEquals("mock-openai-chat-01", commitReq.getChannelCode());

        assertTrue(data.isQuotaSettled());
        assertEquals(0, new BigDecimal("2.0").compareTo(data.getCost()));
        assertNotNull(data.getCostDetails());

        verify(reconcileDiffRepo).insertIgnore(
                eq("LATE_COMMIT:req-late-1"),
                eq(QuotaReconcileDiffRepo.DIFF_TYPE_LATE_COMMIT),
                eq("ak-child-1"),
                eq("2026-12"),
                eq("req-late-1"),
                any(BigDecimal.class),
                any(BigDecimal.class),
                eq(BigDecimal.ZERO),
                eq(QuotaReconcileDiffRepo.STATUS_OPEN),
                anyString());
    }

    @Test
    public void settle_enforcePostResponseSafetyBlockStillCommitsUsingQuotaUpstreamUsage() {
        EndpointProcessData data = baseChatProcessData("req-post-safety-1", true);
        CompletionResponse.TokenUsage upstreamUsage = CompletionResponse.TokenUsage.builder()
                .prompt_tokens(2000)
                .completion_tokens(1000)
                .total_tokens(3000)
                .build();
        data.setQuotaUpstreamSucceeded(true);
        data.setQuotaUpstreamUsage(upstreamUsage);
        // 模拟 EndpointResponseAdvice 覆盖为 400 错误响应，且 CompletionLogHandler 将 usage 置 0
        data.setResponse(OpenapiResponse.errorResponse(new OpenapiResponse.OpenapiError("safety_check", "blocked", 400)));
        data.setUsage(CompletionResponse.TokenUsage.builder().prompt_tokens(0).completion_tokens(0).total_tokens(0).build());

        settlementService.settle(data);

        // 2000 * 1/1000 + 1000 * 2/1000 = 4.0 分 = 40000 微厘
        assertEquals(1, ledgerService.commitRequests.size());
        assertEquals(0, ledgerService.cancelRequests.size());
        assertEquals(40_000L, ledgerService.commitRequests.get(0).getActualMicroCents());
        assertEquals(QuotaSettlementService.BILLING_SOURCE_UPSTREAM_USAGE, ledgerService.commitRequests.get(0).getBillingSource());
        assertTrue(data.isQuotaSettled());
        assertEquals(0, new BigDecimal("4.0").compareTo(data.getCost()));
    }

    @Test
    public void settle_enforceNonChatEndpointUsesDirectCommit() {
        EndpointProcessData data = new EndpointProcessData();
        data.setInnerLog(true);
        data.setRequestId("req-emb-1");
        data.setAkCode("ak-child-1");
        data.setParentAkCode("ak-parent-1");
        data.setEndpoint("/v1/embeddings");
        data.setModel("text-embedding-3");
        data.setChannelCode("ch-emb-1");
        data.setPriceInfo(EMBEDDING_PRICE_INFO);
        EmbeddingResponse.TokenUsage embUsage = new EmbeddingResponse.TokenUsage();
        embUsage.setPrompt_tokens(2000);
        data.setUsage(embUsage);

        settlementService.settle(data);

        // 2000 * 0.5/1000 = 1.0 分 = 10000 微厘
        assertEquals(0, ledgerService.commitRequests.size());
        assertEquals(0, ledgerService.cancelRequests.size());
        assertEquals(1, ledgerService.directCommitRequests.size());
        QuotaDirectCommitRequest req = ledgerService.directCommitRequests.get(0);
        assertEquals(10_000L, req.getActualMicroCents());
        assertEquals("/v1/embeddings", req.getEndpoint());
        assertEquals("ch-emb-1", req.getChannelCode());
        assertTrue(data.isQuotaSettled());
        assertEquals(0, new BigDecimal("1.0").compareTo(data.getCost()));
    }

    @Test
    public void settle_enforceHttp500ErrorWithSynthesizedUsageCancelsInsteadOfCommitting() {
        EndpointProcessData data = baseChatProcessData("req-http-500-1", true);
        CompletionResponse errorResp = new CompletionResponse();
        errorResp.setError(new OpenapiResponse.OpenapiError("server_error", "Mock upstream internal server error (500)", 500));
        data.setResponse(errorResp);

        // 先跑一遍 CompletionLogHandler，真实复现坑点 1：500 响应会被补算出非零 prompt_tokens
        new CompletionLogHandler().process(data);
        assertTrue(data.getUsage() instanceof CompletionResponse.TokenUsage);
        assertTrue("CompletionLogHandler should synthesize non-zero prompt_tokens for HTTP 500",
                ((CompletionResponse.TokenUsage) data.getUsage()).getPrompt_tokens() > 0);

        settlementService.settle(data);

        assertEquals(0, ledgerService.commitRequests.size());
        assertEquals(1, ledgerService.cancelRequests.size());
        assertEquals("req-http-500-1", ledgerService.cancelRequests.get(0).getRequestId());
        assertFalse(ledgerService.cancelRequests.get(0).isZombie());
        assertTrue(data.isQuotaCancelled());
        assertTrue(data.isQuotaSettled());
        assertEquals(0, BigDecimal.ZERO.compareTo(data.getCost()));
        assertNull(data.getCostDetails());
    }

    @Test
    public void settle_enforceMidStreamAbortEstimatesFromCachedInputAndChoiceBuffer() {
        // Case A: 吐出 3 chunk 后断流，且模拟 StageLoggingProcessor 已将 request 置 null
        EndpointProcessData dataA = baseChatProcessData("req-sse-abort-1", true);
        dataA.setQuotaStream(true);
        dataA.setQuotaStreamDone(false);
        dataA.setQuotaStreamAborted(true);
        dataA.setQuotaEstimatedInputTokens(400);
        dataA.setRequest(null);

        CompletionResponse abortedResp = new CompletionResponse();
        abortedResp.setChoices(Collections.singletonList(
                CompletionResponse.assistantMessageChoice(null, "Bella gateway streaming")));
        abortedResp.setError(new OpenapiResponse.OpenapiError("channel_error", "connection reset", 502));
        dataA.setResponse(abortedResp);

        settlementService.settle(dataA);

        // input=400, "Bella gateway streaming"(23 bytes) -> output=12 tokens
        // cost = 400 * 1.0/1000 + 12 * 2.0/1000 = 0.424 分 = 4240 微厘
        assertEquals(1, ledgerService.commitRequests.size());
        assertEquals(0, ledgerService.cancelRequests.size());
        QuotaCommitRequest commitReq = ledgerService.commitRequests.get(0);
        assertEquals(QuotaSettlementService.BILLING_SOURCE_ESTIMATED_ON_ABORT, commitReq.getBillingSource());
        assertEquals(4_240L, commitReq.getActualMicroCents());
        assertTrue(dataA.isQuotaSettled());
        assertEquals(0, new BigDecimal("0.424").compareTo(dataA.getCost()));
        assertNotNull(dataA.getCostDetails());
        assertTrue(dataA.getUsage() instanceof CompletionResponse.TokenUsage);
        CompletionResponse.TokenUsage estimatedUsage = (CompletionResponse.TokenUsage) dataA.getUsage();
        assertEquals(400, estimatedUsage.getPrompt_tokens());
        assertEquals(12, estimatedUsage.getCompletion_tokens());
        assertEquals(412, estimatedUsage.getTotal_tokens());

        // Case B: 0 chunk 断流无已吐内容 -> 走 CANCEL 释放冻结
        EndpointProcessData dataB = baseChatProcessData("req-sse-abort-empty", true);
        dataB.setQuotaStream(true);
        dataB.setQuotaStreamDone(false);
        dataB.setQuotaStreamAborted(true);
        CompletionResponse emptyResp = new CompletionResponse();
        emptyResp.setChoices(Collections.emptyList());
        dataB.setResponse(emptyResp);

        settlementService.settle(dataB);

        assertEquals(1, ledgerService.commitRequests.size());
        assertEquals(1, ledgerService.cancelRequests.size());
        assertEquals("req-sse-abort-empty", ledgerService.cancelRequests.get(0).getRequestId());
        assertTrue(dataB.isQuotaCancelled());
        assertTrue(dataB.isQuotaSettled());
        assertEquals(0, BigDecimal.ZERO.compareTo(dataB.getCost()));
        assertNull(dataB.getCostDetails());
    }

    @Test
    public void settle_rollbackToOffStillSettlesInFlightFrozenRequestAndShadowNeverSetsQuotaSettled() {
        // Case A: 全局开关紧急回滚为 OFF，但在途已冻结请求（ENFORCE / 2026-11）仍须按快照结账解冻（RFC 7.4）
        properties.setMode(QuotaMode.OFF);
        EndpointProcessData dataA = baseChatProcessData("req-rollback-1", true);
        dataA.setQuotaFreezeMode(QuotaMode.ENFORCE.name());
        dataA.setQuotaMonth("2026-11");
        CompletionResponse respA = successChatResponse(1000, 500);
        dataA.setResponse(respA);
        dataA.setUsage(respA.getUsage());

        settlementService.settle(dataA);

        assertEquals(1, ledgerService.commitRequests.size());
        assertEquals(0, ledgerService.cancelRequests.size());
        QuotaCommitRequest commitA = ledgerService.commitRequests.get(0);
        assertTrue(commitA.getRoute().isEnforce());
        assertEquals("2026-11", commitA.getMonth());
        assertEquals(20_000L, commitA.getActualMicroCents());
        assertTrue(dataA.isQuotaSettled());
        assertEquals(0, new BigDecimal("2.0").compareTo(dataA.getCost()));
        assertNotNull(dataA.getCostDetails());

        // Case B: SHADOW 模式结算（即便命中 ORPHAN_COMMITTED），绝不置 quotaSettled、不覆写 cost/costDetails、不写正式对账表
        properties.setMode(QuotaMode.SHADOW);
        ledgerService.nextCommitStatus = QuotaCommitResult.Status.ORPHAN_COMMITTED;
        EndpointProcessData dataB = baseChatProcessData("req-shadow-1", true);
        dataB.setQuotaFreezeMode(QuotaMode.SHADOW.name());
        dataB.setQuotaMonth("2026-12");
        CompletionResponse respB = successChatResponse(1000, 500);
        dataB.setResponse(respB);
        dataB.setUsage(respB.getUsage());

        settlementService.settle(dataB);

        assertEquals(2, ledgerService.commitRequests.size());
        QuotaCommitRequest commitB = ledgerService.commitRequests.get(1);
        assertTrue(commitB.getRoute().isShadow());
        assertEquals("2026-12", commitB.getMonth());
        assertEquals(20_000L, commitB.getActualMicroCents());
        assertFalse(dataB.isQuotaSettled());
        assertNull(dataB.getCost());
        assertNull(dataB.getCostDetails());
        verify(reconcileDiffRepo, never()).insertIgnore(
                anyString(), anyString(), anyString(), anyString(), anyString(),
                any(BigDecimal.class), any(BigDecimal.class), any(BigDecimal.class),
                anyByte(), anyString());
    }

    @Test
    public void settle_fallbackOpenUnfrozenSkipsDirectCommitAndSettlesLocally() {
        properties.setMode(QuotaMode.ENFORCE);
        properties.setGrayPercent(100);
        EndpointProcessData data = baseChatProcessData("req-fallback-open-1", false);
        data.setQuotaFallbackOpen(true);
        CompletionResponse resp = successChatResponse(1000, 500);
        data.setResponse(resp);
        data.setUsage(resp.getUsage());
        data.setQuotaUpstreamUsage(resp.getUsage());

        settlementService.settle(data);

        assertEquals(0, ledgerService.directCommitRequests.size());
        assertEquals(0, ledgerService.commitRequests.size());
        assertEquals(0, ledgerService.cancelRequests.size());
        assertTrue(data.isQuotaSettled());
        assertTrue(data.isQuotaFallbackOpen());
        assertEquals(0, new BigDecimal("2.0").compareTo(data.getCost()));
        assertNotNull(data.getCostDetails());
    }

    private EndpointProcessData baseChatProcessData(String requestId, boolean frozen) {
        EndpointProcessData data = new EndpointProcessData();
        data.setInnerLog(true);
        data.setRequestId(requestId);
        data.setAkCode("ak-child-1");
        data.setParentAkCode("ak-parent-1");
        data.setEndpoint("/v1/chat/completions");
        data.setModel("mock-gpt-4o");
        data.setChannelCode("mock-openai-chat-01");
        data.setPriceInfo(CHAT_PRICE_INFO);
        data.setRequest(CompletionRequest.builder()
                .model("mock-gpt-4o")
                .messages(Collections.singletonList(Message.builder().role("user").content("hello world").build()))
                .build());
        if(frozen) {
            data.setQuotaFrozen(true);
            data.setQuotaMonth("2026-12");
            data.setQuotaFreezeMode(QuotaMode.ENFORCE.name());
            data.setQuotaEstimatedInputTokens(100);
        }
        return data;
    }

    private CompletionResponse successChatResponse(int promptTokens, int completionTokens) {
        CompletionResponse response = new CompletionResponse();
        response.setId("chatcmpl-1");
        response.setChoices(Collections.singletonList(CompletionResponse.assistantMessageChoice(null, "ok")));
        response.setUsage(CompletionResponse.TokenUsage.builder()
                .prompt_tokens(promptTokens)
                .completion_tokens(completionTokens)
                .total_tokens(promptTokens + completionTokens)
                .build());
        return response;
    }

    private static class RecordingLedgerService extends RedisQuotaLedgerService {
        private final List<QuotaCommitRequest> commitRequests = new ArrayList<>();
        private final List<QuotaCancelRequest> cancelRequests = new ArrayList<>();
        private final List<QuotaDirectCommitRequest> directCommitRequests = new ArrayList<>();
        private QuotaCommitResult.Status nextCommitStatus = QuotaCommitResult.Status.OK;

        RecordingLedgerService() {
            super(mock(RedissonClient.class), mock(LuaScriptExecutor.class), (ak, month) -> BigDecimal.ZERO);
        }

        @Override
        public QuotaCommitResult commit(QuotaCommitRequest request) {
            commitRequests.add(request);
            return QuotaCommitResult.builder()
                    .status(nextCommitStatus)
                    .frozenMicroCents(50_000L)
                    .actualMicroCents(request.getActualMicroCents())
                    .build();
        }

        @Override
        public QuotaCancelResult cancel(QuotaCancelRequest request) {
            cancelRequests.add(request);
            return QuotaCancelResult.builder()
                    .status(QuotaCancelResult.Status.OK)
                    .detail("CANCELLED")
                    .releasedFrozenMicroCents(50_000L)
                    .build();
        }

        @Override
        public QuotaDirectCommitResult directCommit(QuotaDirectCommitRequest request) {
            directCommitRequests.add(request);
            return QuotaDirectCommitResult.builder()
                    .status(QuotaDirectCommitResult.Status.OK)
                    .actualMicroCents(request.getActualMicroCents())
                    .build();
        }
    }
}
