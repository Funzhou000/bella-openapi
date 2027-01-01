package com.ke.bella.openapi.endpoints;

import java.io.IOException;
import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;

import com.ke.bella.queue.QueueClient;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import com.ke.bella.openapi.BellaContext;
import com.ke.bella.openapi.EndpointContext;
import com.ke.bella.openapi.EndpointProcessData;
import com.ke.bella.openapi.annotations.EndpointAPI;
import com.ke.bella.openapi.apikey.ApikeyInfo;
import com.ke.bella.openapi.billing.quota.QuotaAmountConverter;
import com.ke.bella.openapi.billing.quota.QuotaBillingProperties;
import com.ke.bella.openapi.billing.quota.QuotaCancelRequest;
import com.ke.bella.openapi.billing.quota.QuotaCircuitBreaker;
import com.ke.bella.openapi.billing.quota.QuotaEstimator;
import com.ke.bella.openapi.billing.quota.QuotaFallbackPolicy;
import com.ke.bella.openapi.billing.quota.QuotaFreezeRequest;
import com.ke.bella.openapi.billing.quota.QuotaFreezeResult;
import com.ke.bella.openapi.billing.quota.QuotaLedgerException;
import com.ke.bella.openapi.billing.quota.QuotaMetricsRecorder;
import com.ke.bella.openapi.billing.quota.QuotaMode;
import com.ke.bella.openapi.billing.quota.QuotaRouteDecision;
import com.ke.bella.openapi.billing.quota.QuotaRouteResolver;
import com.ke.bella.openapi.billing.quota.RedisQuotaLedgerService;
import org.redisson.client.RedisException;
import com.ke.bella.openapi.common.exception.BizParamCheckException;
import com.ke.bella.openapi.common.exception.BellaException;
import com.ke.bella.openapi.endpoints.async.AsyncExecutor;
import com.ke.bella.openapi.protocol.AdaptorManager;
import com.ke.bella.openapi.protocol.ChannelRouter;
import com.ke.bella.openapi.protocol.RequestInputBlockUtils;
import com.ke.bella.openapi.protocol.RouteAffinityKeyGenerator;
import com.ke.bella.openapi.protocol.completion.CompletionAdaptor;
import com.ke.bella.openapi.protocol.completion.CompletionAdaptorDelegator;
import com.ke.bella.openapi.protocol.completion.CompletionProperty;
import com.ke.bella.openapi.protocol.completion.CompletionRequest;
import com.ke.bella.openapi.protocol.completion.CompletionResponse;
import com.ke.bella.openapi.protocol.completion.DirectPassthroughAdaptor;
import com.ke.bella.openapi.protocol.completion.QueueAdaptor;
import com.ke.bella.openapi.protocol.completion.ToolCallSimulator;
import com.ke.bella.openapi.protocol.completion.callback.StreamCallbackProvider;
import com.ke.bella.openapi.protocol.limiter.LimiterManager;
import com.ke.bella.openapi.protocol.log.EndpointLogger;
import com.ke.bella.openapi.safety.ISafetyCheckService;
import com.ke.bella.openapi.safety.SafetyCheckHelper;
import com.ke.bella.openapi.safety.SafetyCheckRequest;
import com.ke.bella.openapi.service.EndpointDataService;
import com.ke.bella.openapi.tables.pojos.ChannelDB;
import com.ke.bella.openapi.utils.DateTimeUtils;
import com.ke.bella.openapi.utils.JacksonUtils;
import com.ke.bella.openapi.utils.SseHelper;

import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.extern.slf4j.Slf4j;

@EndpointAPI
@RestController
@RequestMapping("/v1/chat")
@Tag(name = "chat")
@Slf4j
public class ChatController {
    @Autowired
    private ChannelRouter router;
    @Autowired
    private RouteAffinityKeyGenerator routeAffinityKeyGenerator;
    @Autowired
    private AdaptorManager adaptorManager;
    @Autowired
    private LimiterManager limiterManager;
    @Autowired
    private EndpointLogger logger;
    @Autowired
    private ISafetyCheckService.IChatSafetyCheckService safetyCheckService;
    @Autowired
    private EndpointDataService endpointDataService;
    @Value("${bella.openapi.max-models-per-request:3}")
    private Integer maxModelsPerRequest;
    @Autowired
    private QueueClient queueClient;
    @Autowired
    private AsyncExecutor asyncExecutor;
    @Autowired(required = false)
    private QuotaRouteResolver quotaRouteResolver;
    @Autowired(required = false)
    private QuotaEstimator quotaEstimator;
    @Autowired(required = false)
    private RedisQuotaLedgerService redisQuotaLedgerService;
    @Autowired(required = false)
    private QuotaBillingProperties quotaBillingProperties;
    @Autowired(required = false)
    private QuotaCircuitBreaker quotaCircuitBreaker;
    @Autowired(required = false)
    private QuotaFallbackPolicy quotaFallbackPolicy;
    @Autowired(required = false)
    private QuotaMetricsRecorder quotaMetricsRecorder;

    @PostMapping("/completions")
    public Object completion(HttpServletRequest httpRequest, HttpServletResponse httpResponse) throws IOException {
        String endpoint = httpRequest.getRequestURI();
        boolean isDirectMode = BellaContext.isDirectMode();

        // Read and parse request body (common for both modes)
        byte[] bodyBytes = IOUtils.toByteArray(httpRequest.getInputStream());
        CompletionRequest request = JacksonUtils.deserialize(bodyBytes, CompletionRequest.class);

        // Get model from request or header (direct mode uses X-BELLA-MODEL header)
        String model = isDirectMode ? BellaContext.getDirectModel() : request.getModel();

        // Set endpoint data (common for both modes)
        endpointDataService.setEndpointData(endpoint, model, request);

        // Check for direct mode
        if(isDirectMode) {
            return processDirectModeRequest(endpoint, bodyBytes, httpResponse);
        }

        if(request.isStream()) {
            return processCompletionWithFallback(endpoint, model, request);
        }

        return asyncExecutor.submit(httpRequest, () -> processCompletionWithFallback(endpoint, model, request));
    }

    private Object processCompletionWithFallback(String endpoint, String model, CompletionRequest request) {
        // Handle multi-model requests
        if(model != null && model.contains(",")) {

            // Try each model in order
            String[] models = model.split(",");
            int maxNum = models.length;
            // Validate model count
            if(models.length > maxModelsPerRequest) {
                log.warn("请求模型数量超过最大限制: " + maxModelsPerRequest);
                maxNum = maxModelsPerRequest;
            }
            Exception lastException = null;

            for (int i = 0; i < maxNum; i++) {
                CompletionRequest processedRequest = request.copyRequest();
                String singleModel = models[i];
                String trimmedModel = singleModel.trim();
                processedRequest.setModel(trimmedModel);
                EndpointContext.getProcessData().setModel(trimmedModel);

                try {
                    return processCompletionRequest(endpoint, trimmedModel, processedRequest);
                } catch (Exception e) {
                    // Log the exception and continue to the next model
                    lastException = e;
                }
            }

            // If we get here, all models failed
            if(lastException != null) {
                throw BellaException.fromException(lastException);
            } else {
                throw new BizParamCheckException("所有指定的模型都无法处理请求");
            }
        }

        // Single model processing
        return processCompletionRequest(endpoint, model, request);
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    private Object processCompletionRequest(String endpoint, String model, CompletionRequest request) {
        boolean isMock = EndpointContext.getProcessData().isMock();
        EndpointContext.getProcessData().setModel(model);
        String affinityKey = routeAffinityKeyGenerator.forChat(endpoint, model, request);

        EndpointProcessData processData = EndpointContext.getProcessData();
        List<ChannelDB> channels = router.routeCandidates(endpoint, model, EndpointContext.getApikey(), isMock, false, affinityKey);
        QuotaRouteDecision quotaRoute = tryFreezeQuota(request, model, channels, processData);
        BellaException lastRateLimitException = null;
        boolean concurrentIncremented = false;

        for (ChannelDB channel : channels) {
            SseEmitter attemptSse = null;
            try {
                ChannelContext ctx = initializeChannel(endpoint, channel);
                if(!concurrentIncremented && !processData.isPrivate()) {
                    limiterManager.incrementConcurrentCount(processData.getAkCode(), model);
                    concurrentIncremented = true;
                }
                attemptSse = request.isStream()
                        ? SseHelper.createSse(1000L * 60 * 30, processData.getRequestId())
                        : null;
                return processCompletionWithChannel(request, channel, ctx, attemptSse, affinityKey);
            } catch (Exception e) {
                if(attemptSse != null) {
                    attemptSse.complete();
                }
                BellaException bellaException = BellaException.fromException(e);
                if(Integer.valueOf(429).equals(bellaException.getHttpCode())) {
                    lastRateLimitException = bellaException;
                    log.warn("当前渠道返回429，即将进行重试: endpoint={}, model={}, channelCode={}", endpoint, model, channel.getChannelCode());
                } else {
                    // 仅当上游尚未返回有效响应时主动释放冻结；响应后 safetyCheck 拦截交由 EndpointLogger 走 COMMIT
                    if(!processData.isQuotaUpstreamSucceeded()) {
                        cancelFreezeIfNeeded(processData, quotaRoute);
                    }
                    throw bellaException;
                }
            }
        }

        cancelFreezeIfNeeded(processData, quotaRoute);
        if(lastRateLimitException != null) {
            throw lastRateLimitException;
        } else {
            throw new BellaException.RateLimitException("渠道当前负载过高，请稍后重试");
        }
    }

    /**
     * 在进入候选渠道循环前，按最高有效计费单价一次性执行配额预冻结（RFC 3.1 / 4.1）。
     * <p>
     * 实现契约：
     * <ol>
     *     <li>前置跳过：mock 请求、channels 为空、配额依赖未注入、apikey/code/requestId 为空时直接返回 {@code null}；</li>
     *     <li>通过 {@code quotaRouteResolver.resolve(apikey)} 获取路由决策，若 {@code route.isOff()} 直接返回 {@code null}；</li>
     *     <li>估算 {@code inputTokens = quotaEstimator.estimateInputTokens(request)} 与
     *         {@code maxFrozenMicroCents = quotaEstimator.estimateMaxFrozenMicroCents(request, model, channels, inputTokens)}；
     *         若 {@code maxFrozenMicroCents <= 0L} 直接返回 {@code null}；</li>
     *     <li>构造 {@link QuotaFreezeRequest}：
     *         {@code month = DateTimeUtils.getCurrentMonth()}；
     *         {@code expireAtMs = System.currentTimeMillis() + (stream ? 35min : 5min)}（走 {@link #resolveFreezeExpireMs(boolean)}）；
     *         {@code childQuotaMicroCents = toQuotaMicroCents(apikey.getMonthQuota())}；
     *         {@code parentQuotaMicroCents = apikey.getParentInfo() != null ? toQuotaMicroCents(apikey.getParentInfo().getMonthQuota()) : 0L}；</li>
     *     <li>按模式执行 {@code redisQuotaLedgerService.freeze(freezeRequest)}：
     *         <ul>
     *             <li>{@code SHADOW}：捕获全部 {@link RuntimeException} 仅打 WARN 绝不拦请求；拒绝仅打 WARN 不抛 429；
     *                 若 {@code isFrozen()}（或 {@code isAlreadyExists() && "FROZEN".equals(existingStatus)}），
     *                 写 {@code quotaFrozen=true / quotaMonth / quotaFreezeMode="SHADOW" / quotaEstimatedInputTokens}；</li>
     *             <li>{@code ENFORCE}：若 {@code isRejected()}，调
     *                 {@code EndpointContext.markPreChannelFailure(EndpointProcessData.FailureStage.ADMISSION)}
     *                 并抛 {@code new BellaException.RateLimitException(buildFreezeRejectionMessage(result, apikey))}；
     *                 若 {@code isFrozen()}（或 {@code isAlreadyExists() && "FROZEN".equals(existingStatus)}），
     *                 写 {@code quotaFrozen=true / quotaMonth / quotaFreezeMode="ENFORCE" / quotaEstimatedInputTokens}；</li>
     *         </ul>
     *     </li>
     *     <li>返回 {@code route} 供后续异常分支释放冻结使用。</li>
     * </ol>
     */
    private QuotaRouteDecision tryFreezeQuota(CompletionRequest request, String model, List<ChannelDB> channels,
            EndpointProcessData processData) {
        if(processData == null || processData.isMock()
                || request == null || CollectionUtils.isEmpty(channels)
                || quotaRouteResolver == null || quotaEstimator == null || redisQuotaLedgerService == null) {
            return null;
        }
        ApikeyInfo apikey = EndpointContext.getApikeyIgnoreNull();
        if(apikey == null || StringUtils.isBlank(apikey.getCode()) || StringUtils.isBlank(processData.getRequestId())) {
            return null;
        }

        QuotaRouteDecision route = quotaRouteResolver.resolve(apikey);
        if(route == null || route.isOff()) {
            return null;
        }
        if(route.isEnforce() && processData.isQuotaFallbackOpen()) {
            return null;
        }

        int inputTokens = quotaEstimator.estimateInputTokens(request);
        long maxFrozenMicroCents = quotaEstimator.estimateMaxFrozenMicroCents(request, model, channels, inputTokens);
        if(maxFrozenMicroCents <= 0L) {
            return null;
        }

        String month = DateTimeUtils.getCurrentMonth();
        long expireAtMs = System.currentTimeMillis() + resolveFreezeExpireMs(request.isStream());
        long childQuotaMicroCents = toQuotaMicroCents(apikey.getMonthQuota());
        long parentQuotaMicroCents = apikey.getParentInfo() != null
                ? toQuotaMicroCents(apikey.getParentInfo().getMonthQuota())
                : 0L;

        QuotaFreezeRequest freezeRequest = QuotaFreezeRequest.builder()
                .route(route)
                .requestId(processData.getRequestId())
                .month(month)
                .frozenMicroCents(maxFrozenMicroCents)
                .childQuotaMicroCents(childQuotaMicroCents)
                .parentQuotaMicroCents(parentQuotaMicroCents)
                .expireAtMs(expireAtMs)
                .build();

        if(route.isShadow()) {
            QuotaCircuitBreaker.Permit permit = quotaCircuitBreaker != null
                    ? quotaCircuitBreaker.tryAcquire()
                    : QuotaCircuitBreaker.Permit.BYPASSED;
            if(!permit.isAllowed()) {
                log.warn("[QUOTA-SHADOW] freeze skipped because circuit breaker is OPEN: requestId={}, akCode={}",
                        processData.getRequestId(), route.getAkCode());
                return route;
            }
            long startNs = System.nanoTime();
            boolean recorded = false;
            try {
                QuotaFreezeResult result = redisQuotaLedgerService.freeze(freezeRequest);
                long elapsedNs = System.nanoTime() - startNs;
                recordFreezeLatency(QuotaMode.SHADOW, elapsedNs);
                if(quotaCircuitBreaker != null) {
                    quotaCircuitBreaker.recordSuccess(permit, TimeUnit.NANOSECONDS.toMillis(elapsedNs));
                }
                recorded = true;
                if(result != null) {
                    if(result.isFrozen()
                            || (result.isAlreadyExists() && "FROZEN".equals(result.getExistingStatus()))) {
                        recordFreezeResult(QuotaMetricsRecorder.RESULT_OK);
                        markQuotaFrozen(processData, month, route.getMode().name(), inputTokens);
                    } else if(result.isRejected()) {
                        recordFreezeResult(QuotaMetricsRecorder.RESULT_INSUFFICIENT);
                        log.warn("[QUOTA-SHADOW] freeze would reject: requestId={}, akCode={}, status={}, usedMicroCents={}, frozenMicroCents={}",
                                processData.getRequestId(), route.getAkCode(), result.getStatus(),
                                result.getCurrentUsedMicroCents(), result.getCurrentFrozenMicroCents());
                    } else if(result.isAlreadyExists()) {
                        log.warn("[QUOTA-SHADOW] freeze skipped due to existing request state: requestId={}, existingStatus={}",
                                processData.getRequestId(), result.getExistingStatus());
                    }
                }
            } catch (QuotaLedgerException | RedisException e) {
                recordFreezeLatency(QuotaMode.SHADOW, System.nanoTime() - startNs);
                if(quotaCircuitBreaker != null) {
                    quotaCircuitBreaker.recordInfraFailure(permit);
                }
                recorded = true;
                recordFreezeResult(QuotaMetricsRecorder.RESULT_INFRA_ERROR);
                log.warn("[QUOTA-SHADOW] freeze failed and ignored: requestId={}, akCode={}",
                        processData.getRequestId(), route.getAkCode(), e);
            } catch (RuntimeException e) {
                recordFreezeLatency(QuotaMode.SHADOW, System.nanoTime() - startNs);
                recorded = true;
                log.warn("[QUOTA-SHADOW] freeze failed and ignored: requestId={}, akCode={}",
                        processData.getRequestId(), route.getAkCode(), e);
            } finally {
                if(!recorded && quotaCircuitBreaker != null) {
                    quotaCircuitBreaker.recordInfraFailure(permit);
                }
            }
            return route;
        }

        QuotaCircuitBreaker.Permit permit = quotaCircuitBreaker != null
                ? quotaCircuitBreaker.tryAcquire()
                : QuotaCircuitBreaker.Permit.BYPASSED;
        if(!permit.isAllowed()) {
            enforceQuotaFallbackOrUnavailable(apikey, processData);
            return null;
        }

        long startNs = System.nanoTime();
        boolean recorded = false;
        QuotaFreezeResult result;
        try {
            result = redisQuotaLedgerService.freeze(freezeRequest);
            long elapsedNs = System.nanoTime() - startNs;
            recordFreezeLatency(QuotaMode.ENFORCE, elapsedNs);
            // 无论 OK 或业务 429，Redis 基础设施均正常，严禁计入熔断失败
            if(quotaCircuitBreaker != null) {
                quotaCircuitBreaker.recordSuccess(permit, TimeUnit.NANOSECONDS.toMillis(elapsedNs));
            }
            recorded = true;
        } catch (QuotaLedgerException | RedisException e) {
            recordFreezeLatency(QuotaMode.ENFORCE, System.nanoTime() - startNs);
            if(quotaCircuitBreaker != null) {
                quotaCircuitBreaker.recordInfraFailure(permit);
            }
            recorded = true;
            recordFreezeResult(QuotaMetricsRecorder.RESULT_INFRA_ERROR);
            if(quotaFallbackPolicy != null) {
                quotaFallbackPolicy.enforce(apikey, processData);
                return null;
            }
            throw e;
        } finally {
            if(!recorded && quotaCircuitBreaker != null) {
                quotaCircuitBreaker.recordInfraFailure(permit);
            }
        }

        if(result != null) {
            if(result.isRejected()) {
                recordFreezeResult(QuotaMetricsRecorder.RESULT_INSUFFICIENT);
                EndpointContext.markPreChannelFailure(EndpointProcessData.FailureStage.ADMISSION);
                throw new BellaException.RateLimitException(buildFreezeRejectionMessage(result, apikey));
            }
            if(result.isFrozen()
                    || (result.isAlreadyExists() && "FROZEN".equals(result.getExistingStatus()))) {
                recordFreezeResult(QuotaMetricsRecorder.RESULT_OK);
                markQuotaFrozen(processData, month, route.getMode().name(), inputTokens);
            } else if(result.isAlreadyExists()) {
                log.warn("Quota freeze already exists in non-FROZEN state: requestId={}, akCode={}, existingStatus={}",
                        processData.getRequestId(), route.getAkCode(), result.getExistingStatus());
            }
        }
        return route;
    }

    private void enforceQuotaFallbackOrUnavailable(ApikeyInfo apikey, EndpointProcessData processData) {
        if(quotaFallbackPolicy != null) {
            quotaFallbackPolicy.enforce(apikey, processData);
            return;
        }
        EndpointContext.markPreChannelFailure(EndpointProcessData.FailureStage.ADMISSION);
        throw new BellaException.ServiceUnavailableException("配额服务暂时不可用，请稍后重试");
    }

    private void recordFreezeLatency(QuotaMode mode, long elapsedNs) {
        if(quotaMetricsRecorder != null) {
            quotaMetricsRecorder.recordFreezeLatency(mode, elapsedNs);
        }
    }

    private void recordFreezeResult(String result) {
        if(quotaMetricsRecorder != null) {
            quotaMetricsRecorder.recordFreezeResult(result);
        }
    }

    private static void markQuotaFrozen(EndpointProcessData processData, String month, String freezeMode, int estimatedInputTokens) {
        processData.setQuotaFrozen(true);
        processData.setQuotaMonth(month);
        processData.setQuotaFreezeMode(freezeMode);
        processData.setQuotaEstimatedInputTokens(estimatedInputTokens);
    }

    /**
     * 在安全审核前拦截或全渠道失败退出循环时，主动释放本次请求的冻结额度（RFC 3.1 / 3.2）。
     * <p>
     * 实现契约：
     * <ol>
     *     <li>若 {@code !processData.isQuotaFrozen() || processData.isQuotaCancelled() || route == null || redisQuotaLedgerService == null} 直接返回；</li>
     *     <li>构造 {@link QuotaCancelRequest}（{@code month = StringUtils.defaultIfBlank(processData.getQuotaMonth(), DateTimeUtils.getCurrentMonth())}，
     *         {@code zombie = false}，{@code nowMs = System.currentTimeMillis()}）；</li>
     *     <li>在 {@code try/catch} 内调用 {@code redisQuotaLedgerService.cancel(cancelRequest)}，成功后置 {@code processData.setQuotaCancelled(true)}；
     *         若取消调用自身抛异常，仅打 WARN（不覆盖原始业务异常，也不置 {@code quotaCancelled=true}，留给后续结算出口/Reaper 兜底）。</li>
     * </ol>
     */
    private void cancelFreezeIfNeeded(EndpointProcessData processData, QuotaRouteDecision route) {
        if(processData == null || !processData.isQuotaFrozen() || processData.isQuotaCancelled()
                || route == null || redisQuotaLedgerService == null
                || StringUtils.isBlank(processData.getRequestId())) {
            return;
        }
        if(quotaCircuitBreaker != null && quotaCircuitBreaker.isEnabled()
                && quotaCircuitBreaker.getState() == QuotaCircuitBreaker.State.OPEN) {
            log.warn("Skip quota cancel while circuit breaker is OPEN (Reaper will reclaim): requestId={}, akCode={}, mode={}",
                    processData.getRequestId(), route.getAkCode(), route.getMode());
            return;
        }
        String month = StringUtils.defaultIfBlank(processData.getQuotaMonth(), DateTimeUtils.getCurrentMonth());
        QuotaCancelRequest cancelRequest = QuotaCancelRequest.builder()
                .route(route)
                .requestId(processData.getRequestId())
                .month(month)
                .zombie(false)
                .nowMs(System.currentTimeMillis())
                .build();
        try {
            redisQuotaLedgerService.cancel(cancelRequest);
            processData.setQuotaCancelled(true);
        } catch (RuntimeException e) {
            log.warn("Failed to cancel quota freeze on failure exit: requestId={}, akCode={}, mode={}",
                    processData.getRequestId(), route.getAkCode(), route.getMode(), e);
        }
    }

    private long resolveFreezeExpireMs(boolean stream) {
        if(quotaBillingProperties != null) {
            return stream
                    ? quotaBillingProperties.getEffectiveStreamFreezeExpireMs()
                    : quotaBillingProperties.getEffectiveNonStreamFreezeExpireMs();
        }
        return stream ? 35L * 60 * 1000 : 5L * 60 * 1000;
    }

    private static long toQuotaMicroCents(BigDecimal monthQuotaYuan) {
        if(monthQuotaYuan == null || monthQuotaYuan.signum() <= 0) {
            return 0L;
        }
        return QuotaAmountConverter.yuanToMicroCentsForQuota(monthQuotaYuan);
    }

    private static String buildFreezeRejectionMessage(QuotaFreezeResult result, ApikeyInfo apikey) {
        BigDecimal usedAndFrozenYuan = QuotaAmountConverter
                .microCentsToCents(result.getCurrentUsedMicroCents() + result.getCurrentFrozenMicroCents())
                .movePointLeft(2);
        if(result.getStatus() == QuotaFreezeResult.Status.REJECT_PARENT_QUOTA && apikey.getParentInfo() != null) {
            return "主ak的总额度已达上限, limit:" + apikey.getParentInfo().getMonthQuota() + ", cost:" + usedAndFrozenYuan;
        }
        return "已达每月额度上限, limit:" + apikey.getMonthQuota() + ", cost:" + usedAndFrozenYuan;
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    private Object processCompletionWithChannel(CompletionRequest request, ChannelDB channel, ChannelContext ctx, SseEmitter sse, String affinityKey) {
        boolean isMock = EndpointContext.getProcessData().isMock();
        EndpointProcessData processData = EndpointContext.getProcessData();
        CompletionProperty property = ctx.property;
        ISafetyCheckService<SafetyCheckRequest.Chat> chatSafetyCheckService = ctx.safetyService;
        CompletionRequest currentRequest = request.copyRequest();
        chatSafetyCheckService.safetyCheck(SafetyCheckRequest.Chat.convertFrom(currentRequest, processData, EndpointContext.getApikey()), isMock);
        if(property.isInputReplacementEnabled()) {
            RequestInputBlockUtils.replaceInputBlocksWithText(currentRequest, property);
        }

        CompletionAdaptor adaptor = ctx.adaptor;
        if(isMock) {
            fillMockProperty(property);
        }
        adaptor = decorateAdaptor(adaptor, property, processData, channel);

        if(currentRequest.isStream()) {
            adaptor.streamCompletion(currentRequest, ctx.url, property,
                    StreamCallbackProvider.provide(sse, processData, EndpointContext.getApikey(), logger, chatSafetyCheckService, property));
            cacheAffinity(affinityKey, channel);
            return sse;
        }

        CompletionResponse response = adaptor.completion(currentRequest, ctx.url, property);
        if(response != null && response.getError() != null && Integer.valueOf(429).equals(response.getError().getHttpCode())) {
            throw new BellaException.RateLimitException(response.getError().getMessage());
        }
        if(response != null && response.getError() == null) {
            processData.setQuotaUpstreamSucceeded(true);
            if(response.getUsage() != null) {
                processData.setQuotaUpstreamUsage(response.getUsage());
            }
        }

        chatSafetyCheckService.safetyCheck(SafetyCheckRequest.Chat.convertFrom(response, processData, EndpointContext.getApikey()), isMock);
        cacheAffinity(affinityKey, channel);
        return response;
    }

    private void cacheAffinity(String affinityKey, ChannelDB channel) {
        if(!EndpointContext.getProcessData().isMock() && StringUtils.isNotBlank(affinityKey)) {
            router.setCachedAffinityChannel(affinityKey, channel);
        }
    }

    private void fillMockProperty(CompletionProperty property) {
        Map<String, String> requestInfo = BellaContext.getHeaders();
        String functionCallSimulate = requestInfo.get("X-BELLA-FUNCTION-SIMULATE");
        String mergeReasoningContent = requestInfo.get("X-BELLA-MERGE-REASONING");
        String splitReasoningFromContent = requestInfo.get("X-BELLA-SPLIT-REASONING");
        property.setFunctionCallSimulate("true".equals(functionCallSimulate) || property.isFunctionCallSimulate());
        property.setMergeReasoningContent("true".equals(mergeReasoningContent) || property.isMergeReasoningContent());
        property.setSplitReasoningFromContent("true".equals(splitReasoningFromContent) || property.isSplitReasoningFromContent());
    }

    private CompletionAdaptor<?> decorateAdaptor(CompletionAdaptor<?> adaptor, CompletionProperty property, EndpointProcessData processData, ChannelDB channel) {
        if(ChannelRouter.isQueueChannel(channel)) {
            if(adaptor instanceof CompletionAdaptorDelegator) {
                adaptor = new QueueAdaptor<>((CompletionAdaptorDelegator<?>) adaptor, queueClient, processData);
            } else {
                throw new IllegalStateException(adaptor.getClass().getSimpleName() + "不支持请求代理");
            }
        }
        if(property.isFunctionCallSimulate()) {
            adaptor = new ToolCallSimulator<>(adaptor, processData);
        }
        return adaptor;
    }

    /**
     * Common initialization for both normal and direct mode
     */
    private static class ChannelContext {
        String url;
        CompletionAdaptor<?> adaptor;
        CompletionProperty property;
        ISafetyCheckService<SafetyCheckRequest.Chat> safetyService;
    }

    private ChannelContext initializeChannel(String endpoint, String model, boolean isMock, boolean isDirectMode, String affinityKey) {
        // Route to channel (direct mode skips availability checks)
        ChannelDB channel = router.route(endpoint, model, EndpointContext.getApikey(), isMock, isDirectMode, affinityKey);
        return initializeChannel(endpoint, channel);
    }

    private ChannelContext initializeChannel(String endpoint, ChannelDB channel) {
        endpointDataService.setChannel(channel);

        EndpointProcessData processData = EndpointContext.getProcessData();
        String protocol = processData.getProtocol();
        String url = processData.getForwardUrl();
        String channelInfo = channel.getChannelInfo();

        // Get adaptor and property
        CompletionAdaptor<?> adaptor = adaptorManager.getProtocolAdaptor(endpoint, protocol, CompletionAdaptor.class);
        CompletionProperty property = (CompletionProperty) JacksonUtils.deserialize(channelInfo, adaptor.getPropertyClass());

        EndpointContext.setEncodingType(property.getEncodingType());

        // 初始化安全检查上下文
        ISafetyCheckService<SafetyCheckRequest.Chat> delegator = SafetyCheckHelper.createDelegator(safetyCheckService, property.getSafetyCheckMode());

        ChannelContext ctx = new ChannelContext();
        ctx.url = url;
        ctx.adaptor = adaptor;
        ctx.property = property;
        ctx.safetyService = delegator;
        return ctx;
    }

    /**
     * Process request in direct mode with DirectPassthroughAdaptor:
     * 1. Use X-BELLA-MODEL header for model routing
     * 2. Use X-BELLA-PROTOCOL header to distinguish HTTP vs SSE
     * 3. Skip availability checks, rate limiting, safety checks
     * 4. Direct transparent passthrough - responses written immediately
     * 5. Async processing for logging, metrics
     */
    @SuppressWarnings({ "rawtypes", "unchecked" })
    private Object processDirectModeRequest(String endpoint, byte[] bodyBytes, HttpServletResponse httpResponse) throws IOException {
        String model = BellaContext.getDirectModel();
        ChannelContext ctx = initializeChannel(endpoint, model, false, true, null);

        // Direct mode requires CompletionAdaptorDelegator
        if(!(ctx.adaptor instanceof CompletionAdaptorDelegator)) {
            throw new IllegalStateException("Direct mode requires CompletionAdaptorDelegator, got: " + ctx.adaptor.getClass().getSimpleName());
        }
        CompletionAdaptorDelegator delegator = (CompletionAdaptorDelegator) ctx.adaptor;

        EndpointProcessData processData = EndpointContext.getProcessData();

        // Create DirectPassthroughAdaptor with HttpServletResponse
        // The adaptor will automatically detect stream vs non-stream based on
        // response Content-Type
        // Re-wrap body bytes as InputStream since we already consumed it
        CompletionAdaptor adaptor = new DirectPassthroughAdaptor(delegator, new java.io.ByteArrayInputStream(bodyBytes), ctx.property, httpResponse, logger);
        adaptor.completion(null, ctx.url, ctx.property);
        return null; // Response already written directly
    }
}
