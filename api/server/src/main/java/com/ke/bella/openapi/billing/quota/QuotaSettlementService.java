package com.ke.bella.openapi.billing.quota;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.redisson.client.RedisException;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import com.google.common.collect.Maps;
import com.ke.bella.openapi.EndpointProcessData;
import com.ke.bella.openapi.RequestMetrics;
import com.ke.bella.openapi.db.repo.QuotaReconcileDiffRepo;
import com.ke.bella.openapi.protocol.OpenapiResponse;
import com.ke.bella.openapi.protocol.completion.CompletionRequest;
import com.ke.bella.openapi.protocol.completion.CompletionResponse;
import com.ke.bella.openapi.protocol.cost.CostCalculator;
import com.ke.bella.openapi.protocol.cost.CostDetails;
import com.ke.bella.openapi.protocol.log.CostLogHandler;
import com.ke.bella.openapi.utils.DateTimeUtils;
import com.ke.bella.openapi.utils.GroovyExecutor;
import com.ke.bella.openapi.utils.JacksonUtils;

import lombok.extern.slf4j.Slf4j;

/**
 * 统一同步结算服务（挂入 {@link com.ke.bella.openapi.protocol.log.EndpointLogger#log} 同步段）。
 * <p>
 * 负责在 {@code handler.process(log)} 之后、发布 Disruptor 之前完成：
 * <ul>
 *     <li>回滚期在途请求优雅结账（RFC 7.4）：已冻结请求严格按冻结时记录的 {@code quotaFreezeMode} 与 {@code quotaMonth} 结账；</li>
 *     <li>4 类终态分流（RFC 3.2 / 6.2）：正常上游 {@code usage} → {@code COMMIT(UPSTREAM_USAGE)}、
 *         SSE 断流有下发内容 → {@code COMMIT(ESTIMATED_ON_ABORT)}、
 *         未调上游 / 4xx/5xx / 0 输出断流 / 免计费渠道 → {@code CANCEL}、
 *         非 Chat 端点 → {@code DIRECT_COMMIT}；</li>
 *     <li>新旧隔离（RFC 3.1 / 7.1）：仅 {@code ENFORCE} 回填 {@code cost}/{@code costDetails} 并置 {@code quotaSettled=true}，
 *         且在命中 {@code LATE_COMMITTED}/{@code ORPHAN_COMMITTED} 时幂等登记 {@code quota_reconcile_diff}；
 *         {@code SHADOW} 绝不置 {@code quotaSettled=true}、绝不覆写生产账单字段、绝不写正式工单。</li>
 * </ul>
 */
@Slf4j
@Component
public class QuotaSettlementService {

    public static final String BILLING_SOURCE_UPSTREAM_USAGE = "UPSTREAM_USAGE";
    public static final String BILLING_SOURCE_ESTIMATED_ON_ABORT = "ESTIMATED_ON_ABORT";

    private static final String DIFF_KEY_PREFIX_LATE_COMMIT = "LATE_COMMIT:";
    private static final String DIFF_KEY_PREFIX_ORPHAN_COMMIT = "ORPHAN_COMMIT:";

    private final QuotaRouteResolver routeResolver;
    private final QuotaEstimator estimator;
    private final RedisQuotaLedgerService ledgerService;
    private final QuotaReconcileDiffRepo reconcileDiffRepo;
    private final QuotaBillingProperties properties;
    private final CostLogHandler.CostScripFetcher costScripFetcher;
    private final QuotaCircuitBreaker circuitBreaker;

    public QuotaSettlementService(QuotaRouteResolver routeResolver,
            QuotaEstimator estimator,
            RedisQuotaLedgerService ledgerService,
            QuotaReconcileDiffRepo reconcileDiffRepo,
            QuotaBillingProperties properties,
            CostLogHandler.CostScripFetcher costScripFetcher) {
        this(routeResolver, estimator, ledgerService, reconcileDiffRepo, properties, costScripFetcher, null);
    }

    @Autowired
    public QuotaSettlementService(QuotaRouteResolver routeResolver,
            QuotaEstimator estimator,
            RedisQuotaLedgerService ledgerService,
            QuotaReconcileDiffRepo reconcileDiffRepo,
            QuotaBillingProperties properties,
            @Autowired(required = false) CostLogHandler.CostScripFetcher costScripFetcher,
            @Autowired(required = false) QuotaCircuitBreaker circuitBreaker) {
        this.routeResolver = routeResolver;
        this.estimator = estimator;
        this.ledgerService = ledgerService;
        this.reconcileDiffRepo = reconcileDiffRepo;
        this.properties = properties;
        this.costScripFetcher = costScripFetcher;
        this.circuitBreaker = circuitBreaker;
    }

    /**
     * 同步结算主入口。
     */
    public void settle(EndpointProcessData processData) {
        if(processData == null || processData.isMock() || processData.isQuotaSettled()) {
            return;
        }
        if(StringUtils.isBlank(processData.getAkCode()) || StringUtils.isBlank(processData.getRequestId())) {
            return;
        }

        QuotaRouteDecision route = resolveEffectiveRoute(processData);
        if(route == null || route.isOff()) {
            return;
        }

        if(processData.isQuotaFallbackOpen() && !processData.isQuotaFrozen()) {
            settleFallbackOpenLocally(processData, route);
            return;
        }

        String month = StringUtils.defaultIfBlank(processData.getQuotaMonth(), DateTimeUtils.getCurrentMonth());
        if(processData.isQuotaFrozen()) {
            settleFrozenRequest(processData, route, month);
        } else {
            settleUnfrozenRequest(processData, route, month);
        }
    }

    private void settleFallbackOpenLocally(EndpointProcessData processData, QuotaRouteDecision route) {
        if(!route.isEnforce()) {
            return;
        }
        if(processData.isBillingSkipped()
                || EndpointProcessData.CostExpectation.NOT_APPLICABLE.equals(processData.getCostExpectation())
                || (hasResponseError(processData) && processData.getQuotaUpstreamUsage() == null)) {
            markEnforceSettled(processData, BigDecimal.ZERO, null);
            return;
        }
        Object usageOverride = processData.getQuotaUpstreamUsage();
        CostCalculationResult calc = calculateCost(processData, usageOverride);
        if(usageOverride != null) {
            processData.setUsage(usageOverride);
        }
        markEnforceSettled(processData, calc.getCostCents(), calc.getCostDetails());
        log.warn("[QUOTA-FALLBACK-OPEN] Settled locally without Redis directCommit (pending T+1 backfill): requestId={}, akCode={}, costCents={}",
                processData.getRequestId(), route.getAkCode(), calc.getCostCents());
    }

    private boolean isCircuitOpen() {
        return circuitBreaker != null
                && circuitBreaker.isEnabled()
                && circuitBreaker.getState() == QuotaCircuitBreaker.State.OPEN;
    }

    /**
     * 解析本次结算实际生效的路由决策（支撑 RFC 7.4 回滚期在途请求优雅结账）。
     * <p>
     * 实现契约：
     * <ol>
     *     <li>若 {@code processData.isQuotaFrozen() == true} 且 {@code processData.getQuotaFreezeMode()} 非空：
     *         解析冻结时快照的 {@link QuotaMode}（如 {@code ENFORCE} / {@code SHADOW}），
     *         基于 {@code akCode} / {@code parentAkCode} / {@code rootAkCode} 与
     *         {@link QuotaRouteResolver#computeShard(String, int)} 构造 {@link QuotaRouteDecision}，
     *         <b>即使此时全局配置已回滚为 {@code OFF}，仍须按冻结时模式结账解冻</b>；</li>
     *     <li>否则（未冻结请求，如非 Chat 端点或 Direct Mode），调用
     *         {@code routeResolver.resolve(processData.getAkCode(), processData.getParentAkCode())} 返回实时路由决策。</li>
     * </ol>
     */
    QuotaRouteDecision resolveEffectiveRoute(EndpointProcessData processData) {
        if(processData == null || StringUtils.isBlank(processData.getAkCode())) {
            return null;
        }
        if(processData.isQuotaFrozen() && StringUtils.isNotBlank(processData.getQuotaFreezeMode())) {
            QuotaMode snapshotMode = parseQuotaMode(processData.getQuotaFreezeMode());
            if(snapshotMode != null) {
                String normalizedAk = processData.getAkCode().trim();
                String normalizedParent = StringUtils.isBlank(processData.getParentAkCode())
                        ? ""
                        : processData.getParentAkCode().trim();
                String rootAkCode = normalizedParent.isEmpty() ? normalizedAk : normalizedParent;
                int shardCount = properties != null ? properties.getEffectiveShardCount() : 64;
                int shard = QuotaRouteResolver.computeShard(rootAkCode, shardCount);
                return QuotaRouteDecision.builder()
                        .akCode(normalizedAk)
                        .parentAkCode(normalizedParent)
                        .rootAkCode(rootAkCode)
                        .shard(shard)
                        .hashTag("{q:" + shard + "}")
                        .mode(snapshotMode)
                        .build();
            }
        }
        return routeResolver == null
                ? null
                : routeResolver.resolve(processData.getAkCode(), processData.getParentAkCode());
    }

    private static QuotaMode parseQuotaMode(String modeName) {
        try {
            return QuotaMode.valueOf(modeName.trim().toUpperCase());
        } catch (IllegalArgumentException e) {
            log.warn("Invalid quotaFreezeMode snapshot '{}', fallback to live QuotaRouteResolver", modeName);
            return null;
        }
    }

    /**
     * 处理已冻结请求（{@code quotaFrozen == true}）的 4 级终态分流：
     * <ol>
     *     <li><b>免计费私有渠道（{@code billingSkipped == true}）</b>：
     *         绝不计费，直接执行 {@code CANCEL} 释放冻结（若尚未 {@code quotaCancelled}）；
     *         {@code ENFORCE} 下置 {@code cost=0 / costDetails=null / quotaSettled=true}；</li>
     *     <li><b>存在上游真实 {@code usage}</b>（优先 {@code processData.getQuotaUpstreamUsage()}，
     *         其次当 {@code response instanceof CompletionResponse && response.getError() == null} 时取 {@code response.getUsage()}）：
     *         算费后执行 {@code COMMIT(UPSTREAM_USAGE)}；{@code ENFORCE} 下回填 {@code usage / cost / costDetails}、
     *         置 {@code quotaSettled=true} 并在命中 {@code LATE_COMMITTED}/{@code ORPHAN_COMMITTED} 时调用
     *         {@link #recordReconcileAlertIfNeeded}；</li>
     *     <li><b>流式无上游 {@code usage} 但 {@code choices} 已有下发内容</b>（{@code estimator.hasDeliveredOutput(choices)}）：
     *         <ul>
     *             <li>若为中断/未收到 {@code [DONE]}（{@code processData.isQuotaStream() && (processData.isQuotaStreamAborted() || !processData.isQuotaStreamDone() || hasError)}）：
     *                 调用 {@link #buildEstimatedAbortUsage} 构造粗估 {@code TokenUsage}，算费后执行 {@code COMMIT(ESTIMATED_ON_ABORT)}；</li>
     *             <li>若为正常完成且无报错但上游未返回 {@code usage}（如 {@code supportStreamOptions=false}）：
     *                 沿用 {@code processData.getUsage()} 算费并执行 {@code COMMIT(UPSTREAM_USAGE)}；</li>
     *         </ul>
     *         {@code ENFORCE} 下回填 {@code usage / cost / costDetails}、置 {@code quotaSettled=true} 并检查对账告警；</li>
     *     <li><b>其余兜底</b>（HTTP 500 封装报错、0 chunk 断流、未调上游异常等）：
     *         若尚未 {@code quotaCancelled} 则执行 {@code CANCEL} 并置 {@code quotaCancelled=true}；
     *         {@code ENFORCE} 下置 {@code cost=0 / costDetails=null / quotaSettled=true}。</li>
     * </ol>
     * <p>
     * <b>SHADOW 严格隔离</b>：{@code route.isShadow()} 时所有 Redis 调用须捕获 {@link RuntimeException} 仅打 WARN，
     * 绝不置 {@code quotaSettled=true}，绝不修改 {@code processData.usage/cost/costDetails}，绝不写 {@code quota_reconcile_diff}。
     */
    private void settleFrozenRequest(EndpointProcessData processData, QuotaRouteDecision route, String month) {
        if(ledgerService == null) {
            return;
        }

        // 1. 免计费私有渠道最高优先级：即便上游返回 200 带 usage 也绝不扣费，直接释放冻结
        if(processData.isBillingSkipped()) {
            cancelFrozenRequest(processData, route, month);
            return;
        }

        CompletionResponse completionResponse = asCompletionResponse(processData);
        boolean hasError = hasResponseError(processData);

        // 2. 存在上游真实 usage（正常 200 或响应后 safetyCheck 拦截快照）-> COMMIT(UPSTREAM_USAGE)
        Object upstreamUsage = resolveUpstreamUsage(processData, completionResponse, hasError);
        if(upstreamUsage != null) {
            commitFrozenRequest(processData, route, month, upstreamUsage, BILLING_SOURCE_UPSTREAM_USAGE);
            return;
        }

        // 3. 无上游 usage 但 choices 已有下发内容：区分 SSE 中途断流粗估 vs 正常完成未返 usage
        List<CompletionResponse.Choice> choices = completionResponse != null ? completionResponse.getChoices() : null;
        if(estimator != null && estimator.hasDeliveredOutput(choices)) {
            if(processData.isQuotaStream()
                    && (processData.isQuotaStreamAborted() || !processData.isQuotaStreamDone() || hasError)) {
                CompletionResponse.TokenUsage estimatedUsage = buildEstimatedAbortUsage(processData, choices);
                commitFrozenRequest(processData, route, month, estimatedUsage, BILLING_SOURCE_ESTIMATED_ON_ABORT);
                return;
            }
            if(!hasError && processData.getUsage() != null) {
                commitFrozenRequest(processData, route, month, processData.getUsage(), BILLING_SOURCE_UPSTREAM_USAGE);
                return;
            }
        }

        // 4. 其余兜底（HTTP 500 封装报错、0 chunk 断流、未调上游异常等）-> CANCEL 释放冻结
        cancelFrozenRequest(processData, route, month);
    }

    private static Object resolveUpstreamUsage(EndpointProcessData processData,
            CompletionResponse completionResponse, boolean hasError) {
        if(processData.getQuotaUpstreamUsage() != null) {
            return processData.getQuotaUpstreamUsage();
        }
        if(completionResponse != null && !hasError && completionResponse.getUsage() != null) {
            return completionResponse.getUsage();
        }
        return null;
    }

    private void commitFrozenRequest(EndpointProcessData processData, QuotaRouteDecision route, String month,
            Object usageForCalc, String billingSource) {
        CostCalculationResult calc = calculateCost(processData, usageForCalc);
        long actualMicroCents = calc.toSettlementMicroCents();
        QuotaCommitRequest commitRequest = buildCommitRequest(route, processData, month, actualMicroCents, billingSource);

        if(route.isShadow()) {
            if(isCircuitOpen()) {
                log.warn("[QUOTA-SHADOW] commit skipped while circuit breaker is OPEN: requestId={}, akCode={}",
                        processData.getRequestId(), route.getAkCode());
                return;
            }
            try {
                QuotaCommitResult result = ledgerService.commit(commitRequest);
                recordReconcileAlertIfNeeded(result, route, processData, month, billingSource);
            } catch (QuotaLedgerException | RedisException e) {
                if(circuitBreaker != null) {
                    circuitBreaker.recordInfraFailure(QuotaCircuitBreaker.Permit.NORMAL);
                }
                log.warn("[QUOTA-SHADOW] commit failed and ignored: requestId={}, akCode={}, billingSource={}",
                        processData.getRequestId(), route.getAkCode(), billingSource, e);
            } catch (RuntimeException e) {
                log.warn("[QUOTA-SHADOW] commit failed and ignored: requestId={}, akCode={}, billingSource={}",
                        processData.getRequestId(), route.getAkCode(), billingSource, e);
            }
            return;
        }

        if(isCircuitOpen()) {
            processData.setQuotaFallbackOpen(true);
            if(usageForCalc != null) {
                processData.setUsage(usageForCalc);
            }
            markEnforceSettled(processData, calc.getCostCents(), calc.getCostDetails());
            log.warn("[QUOTA-DEGRADED] commit skipped while circuit breaker is OPEN (pending T+1 backfill): requestId={}, akCode={}, costCents={}",
                    processData.getRequestId(), route.getAkCode(), calc.getCostCents());
            return;
        }

        try {
            QuotaCommitResult result = ledgerService.commit(commitRequest);
            recordReconcileAlertIfNeeded(result, route, processData, month, billingSource);
            if(usageForCalc != null) {
                processData.setUsage(usageForCalc);
            }
            markEnforceSettled(processData, calc.getCostCents(), calc.getCostDetails());
        } catch (QuotaLedgerException | RedisException e) {
            if(circuitBreaker != null) {
                circuitBreaker.recordInfraFailure(QuotaCircuitBreaker.Permit.NORMAL);
            }
            processData.setQuotaFallbackOpen(true);
            if(usageForCalc != null) {
                processData.setUsage(usageForCalc);
            }
            markEnforceSettled(processData, calc.getCostCents(), calc.getCostDetails());
            log.error("[QUOTA-DEGRADED] Quota commit failed, marked fallback open for backfill: requestId={}, akCode={}, billingSource={}",
                    processData.getRequestId(), route.getAkCode(), billingSource, e);
        } catch (RuntimeException e) {
            log.error("Quota commit failed: requestId={}, akCode={}, billingSource={}",
                    processData.getRequestId(), route.getAkCode(), billingSource, e);
        }
    }

    private void cancelFrozenRequest(EndpointProcessData processData, QuotaRouteDecision route, String month) {
        if(route.isShadow()) {
            if(!processData.isQuotaCancelled()) {
                if(isCircuitOpen()) {
                    log.warn("[QUOTA-SHADOW] cancel skipped while circuit breaker is OPEN: requestId={}, akCode={}",
                            processData.getRequestId(), route.getAkCode());
                    return;
                }
                try {
                    ledgerService.cancel(buildCancelRequest(route, processData, month));
                    processData.setQuotaCancelled(true);
                } catch (QuotaLedgerException | RedisException e) {
                    if(circuitBreaker != null) {
                        circuitBreaker.recordInfraFailure(QuotaCircuitBreaker.Permit.NORMAL);
                    }
                    log.warn("[QUOTA-SHADOW] cancel failed and ignored: requestId={}, akCode={}",
                            processData.getRequestId(), route.getAkCode(), e);
                } catch (RuntimeException e) {
                    log.warn("[QUOTA-SHADOW] cancel failed and ignored: requestId={}, akCode={}",
                            processData.getRequestId(), route.getAkCode(), e);
                }
            }
            return;
        }

        if(!processData.isQuotaCancelled()) {
            if(isCircuitOpen()) {
                log.warn("[QUOTA-DEGRADED] cancel skipped while circuit breaker is OPEN (Reaper will reclaim): requestId={}, akCode={}",
                        processData.getRequestId(), route.getAkCode());
                return;
            }
            try {
                ledgerService.cancel(buildCancelRequest(route, processData, month));
                processData.setQuotaCancelled(true);
            } catch (QuotaLedgerException | RedisException e) {
                if(circuitBreaker != null) {
                    circuitBreaker.recordInfraFailure(QuotaCircuitBreaker.Permit.NORMAL);
                }
                log.error("Quota cancel failed: requestId={}, akCode={}",
                        processData.getRequestId(), route.getAkCode(), e);
                return;
            } catch (RuntimeException e) {
                log.error("Quota cancel failed: requestId={}, akCode={}",
                        processData.getRequestId(), route.getAkCode(), e);
                return;
            }
        }
        markEnforceSettled(processData, BigDecimal.ZERO, null);
    }

    /**
     * 构造 SSE 中途断流兜底粗估 {@link CompletionResponse.TokenUsage}（RFC 6.2）。
     * <p>
     * 实现契约：
     * <ol>
     *     <li>输入 Token 优先级：{@code processData.getQuotaEstimatedInputTokens()}（冻结时缓存，免疫 {@code StageLoggingProcessor} 清理 {@code request}）
     *         → 若为空再尝试 {@code estimator.estimateInputTokens((CompletionRequest) processData.getRequest())}
     *         → 再降级读 {@code processData.getRequestMetrics().getInputTokens()} → 兜底 {@code 0}；</li>
     *     <li>输出 Token：调用 {@code estimator.estimateOutputTokens(choices)}；</li>
     *     <li>返回 {@code TokenUsage(prompt_tokens=inputTokens, completion_tokens=outputTokens, total_tokens=inputTokens+outputTokens)}。</li>
     * </ol>
     */
    CompletionResponse.TokenUsage buildEstimatedAbortUsage(EndpointProcessData processData, List<CompletionResponse.Choice> choices) {
        int inputTokens = resolveEstimatedInputTokens(processData);
        int outputTokens = estimator != null ? Math.max(0, estimator.estimateOutputTokens(choices)) : 0;
        long totalTokens = (long) inputTokens + (long) outputTokens;
        return CompletionResponse.TokenUsage.builder()
                .prompt_tokens(inputTokens)
                .completion_tokens(outputTokens)
                .total_tokens((int) Math.min(totalTokens, Integer.MAX_VALUE))
                .build();
    }

    private int resolveEstimatedInputTokens(EndpointProcessData processData) {
        if(processData == null) {
            return 0;
        }
        Integer cachedInputTokens = processData.getQuotaEstimatedInputTokens();
        if(cachedInputTokens != null && cachedInputTokens >= 0) {
            return cachedInputTokens;
        }
        if(processData.getRequest() instanceof CompletionRequest && estimator != null) {
            return Math.max(0, estimator.estimateInputTokens((CompletionRequest) processData.getRequest()));
        }
        RequestMetrics metrics = processData.getRequestMetrics();
        if(metrics != null && metrics.getInputTokens() != null && metrics.getInputTokens() >= 0) {
            return metrics.getInputTokens();
        }
        return 0;
    }

    /**
     * 处理未冻结请求（{@code quotaFrozen == false}，如 {@code ENFORCE}/{@code SHADOW} 下的非 Chat 端点及 Direct Mode）的 {@code DIRECT_COMMIT}。
     * <p>
     * 实现契约：
     * <ol>
     *     <li>若 {@code billingSkipped}、{@code CostExpectation.NOT_APPLICABLE} 或存在响应报错且无有效计费：
     *         不扣费；{@code ENFORCE} 下置 {@code cost=0 / costDetails=null / quotaSettled=true} 后返回；</li>
     *     <li>调用 {@link #calculateCost(EndpointProcessData, Object)}（{@code usageOverride = null}）算费；</li>
     *     <li>若 {@code actualMicroCents > 0L}，构造 {@link QuotaDirectCommitRequest}（含 {@code endpoint}/{@code model}/{@code channelCode}、
     *         {@code billingSource = BILLING_SOURCE_UPSTREAM_USAGE}）调用 {@code ledgerService.directCommit(...)}；</li>
     *     <li>{@code ENFORCE} 下回填 {@code cost / costDetails} 并置 {@code quotaSettled=true}；
     *         {@code SHADOW} 下捕获 {@link RuntimeException} 仅打 WARN，绝不修改 {@code processData} 或置 {@code quotaSettled=true}。</li>
     * </ol>
     */
    private void settleUnfrozenRequest(EndpointProcessData processData, QuotaRouteDecision route, String month) {
        if(ledgerService == null) {
            return;
        }
        if(processData.isBillingSkipped()
                || EndpointProcessData.CostExpectation.NOT_APPLICABLE.equals(processData.getCostExpectation())
                || (hasResponseError(processData) && processData.getQuotaUpstreamUsage() == null)) {
            if(route.isEnforce()) {
                markEnforceSettled(processData, BigDecimal.ZERO, null);
            }
            return;
        }

        Object usageOverride = processData.getQuotaUpstreamUsage();
        CostCalculationResult calc = calculateCost(processData, usageOverride);
        long actualMicroCents = calc.toSettlementMicroCents();

        if(route.isShadow()) {
            if(actualMicroCents > 0L) {
                if(isCircuitOpen()) {
                    log.warn("[QUOTA-SHADOW] directCommit skipped while circuit breaker is OPEN: requestId={}, akCode={}",
                            processData.getRequestId(), route.getAkCode());
                    return;
                }
                try {
                    ledgerService.directCommit(buildDirectCommitRequest(
                            route, processData, month, actualMicroCents, BILLING_SOURCE_UPSTREAM_USAGE));
                } catch (QuotaLedgerException | RedisException e) {
                    if(circuitBreaker != null) {
                        circuitBreaker.recordInfraFailure(QuotaCircuitBreaker.Permit.NORMAL);
                    }
                    log.warn("[QUOTA-SHADOW] directCommit failed and ignored: requestId={}, akCode={}",
                            processData.getRequestId(), route.getAkCode(), e);
                } catch (RuntimeException e) {
                    log.warn("[QUOTA-SHADOW] directCommit failed and ignored: requestId={}, akCode={}",
                            processData.getRequestId(), route.getAkCode(), e);
                }
            }
            return;
        }

        if(actualMicroCents > 0L) {
            if(isCircuitOpen()) {
                processData.setQuotaFallbackOpen(true);
                if(usageOverride != null) {
                    processData.setUsage(usageOverride);
                }
                markEnforceSettled(processData, calc.getCostCents(), calc.getCostDetails());
                log.warn("[QUOTA-DEGRADED] directCommit skipped while circuit breaker is OPEN (pending T+1 backfill): requestId={}, akCode={}, costCents={}",
                        processData.getRequestId(), route.getAkCode(), calc.getCostCents());
                return;
            }
            try {
                ledgerService.directCommit(buildDirectCommitRequest(
                        route, processData, month, actualMicroCents, BILLING_SOURCE_UPSTREAM_USAGE));
            } catch (QuotaLedgerException | RedisException e) {
                if(circuitBreaker != null) {
                    circuitBreaker.recordInfraFailure(QuotaCircuitBreaker.Permit.NORMAL);
                }
                processData.setQuotaFallbackOpen(true);
                if(usageOverride != null) {
                    processData.setUsage(usageOverride);
                }
                markEnforceSettled(processData, calc.getCostCents(), calc.getCostDetails());
                log.error("[QUOTA-DEGRADED] Quota directCommit failed, marked fallback open for backfill: requestId={}, akCode={}",
                        processData.getRequestId(), route.getAkCode(), e);
                return;
            } catch (RuntimeException e) {
                log.error("Quota directCommit failed: requestId={}, akCode={}",
                        processData.getRequestId(), route.getAkCode(), e);
                return;
            }
        }
        if(usageOverride != null) {
            processData.setUsage(usageOverride);
        }
        markEnforceSettled(processData, calc.getCostCents(), calc.getCostDetails());
    }

    /**
     * 与 {@link CostLogHandler} 100% 同源的算费辅助方法（含 batchDiscount 与非 innerLog Groovy 脚本路径）。
     */
    @SuppressWarnings("unchecked")
    protected CostCalculationResult calculateCost(EndpointProcessData processData, Object usageOverride) {
        Object effectiveUsage = usageOverride != null ? usageOverride : processData.getUsage();
        BigDecimal cost = BigDecimal.ZERO;
        CostDetails costDetails = null;
        if(processData.isInnerLog()) {
            if(EndpointProcessData.CostExpectation.NOT_APPLICABLE.equals(processData.getCostExpectation())
                    && usageOverride == null) {
                return CostCalculationResult.ZERO;
            }
            if(processData.getPriceInfo() == null) {
                log.warn("Quota settlement skipped cost calc: priceInfo is null, channelCode={}, requestId={}",
                        processData.getChannelCode(), processData.getRequestId());
                return CostCalculationResult.ZERO;
            }
            if(effectiveUsage == null) {
                log.warn("Quota settlement skipped cost calc: usage is null, endpoint={}, requestId={}",
                        processData.getEndpoint(), processData.getRequestId());
                return CostCalculationResult.ZERO;
            }
            costDetails = CostCalculator.calculate(processData.getEndpoint(), processData.getPriceInfo(), effectiveUsage);
            cost = costDetails == null ? BigDecimal.ZERO : costDetails.getTotalCost();
            if(processData.isBatch() && costDetails != null) {
                Map<String, Object> priceInfoMap = JacksonUtils.deserialize(processData.getPriceInfo(), Map.class);
                double batchDiscount = MapUtils.getDoubleValue(priceInfoMap, "batchDiscount", 1.0);
                costDetails = CostLogHandler.applyDiscount(costDetails, BigDecimal.valueOf(batchDiscount));
                cost = costDetails.getTotalCost();
            }
        } else if(costScripFetcher != null) {
            String script = costScripFetcher.fetchCosetScript(processData.getEndpoint());
            if(script != null) {
                try {
                    Map<String, Object> params = new HashMap<>();
                    Map<String, Object> price = JacksonUtils.toMap(processData.getPriceInfo());
                    params.put("price", price == null ? Maps.newHashMap() : price);
                    params.put("usage", effectiveUsage == null ? Maps.newHashMap() : effectiveUsage);
                    cost = BigDecimal.valueOf(Double.parseDouble(GroovyExecutor.executeScript(script, params).toString()));
                } catch (Exception e) {
                    log.warn("Quota settlement Groovy cost script failed: endpoint={}, requestId={}",
                            processData.getEndpoint(), processData.getRequestId(), e);
                }
            }
        }
        boolean valid = cost != null && BigDecimal.ZERO.compareTo(cost) < 0;
        return new CostCalculationResult(valid ? cost : BigDecimal.ZERO, costDetails);
    }

    /**
     * 命中 {@code LATE_COMMITTED} 或 {@code ORPHAN_COMMITTED} 时幂等登记 {@code quota_reconcile_diff} 告警工单。
     * <p>
     * 仅在 {@code ENFORCE} 模式下落库；{@code SHADOW} 模式仅打 WARN 绝不污染正式表。
     */
    protected void recordReconcileAlertIfNeeded(QuotaCommitResult result,
            QuotaRouteDecision route,
            EndpointProcessData processData,
            String month,
            String billingSource) {
        if(result == null || !result.needsReconcileAlert()) {
            return;
        }
        BigDecimal frozenCents = QuotaAmountConverter.microCentsToCents(result.getFrozenMicroCents());
        BigDecimal actualCents = QuotaAmountConverter.microCentsToCents(result.getActualMicroCents());
        if(route.isShadow()) {
            log.warn("[QUOTA-SHADOW] commit anomaly observed (not persisted): status={}, requestId={}, akCode={}, actualCents={}",
                    result.getStatus(), processData.getRequestId(), route.getAkCode(), actualCents);
            return;
        }
        if(reconcileDiffRepo == null) {
            return;
        }
        boolean isLate = result.getStatus() == QuotaCommitResult.Status.LATE_COMMITTED;
        String diffKey = (isLate ? DIFF_KEY_PREFIX_LATE_COMMIT : DIFF_KEY_PREFIX_ORPHAN_COMMIT) + processData.getRequestId();
        String diffType = isLate
                ? QuotaReconcileDiffRepo.DIFF_TYPE_LATE_COMMIT
                : QuotaReconcileDiffRepo.DIFF_TYPE_ORPHAN_COMMIT;
        String detail = "status=" + result.getStatus()
                + ", endpoint=" + StringUtils.defaultString(processData.getEndpoint())
                + ", channelCode=" + StringUtils.defaultString(processData.getChannelCode())
                + ", frozenCents=" + frozenCents.toPlainString()
                + ", actualCents=" + actualCents.toPlainString()
                + ", billingSource=" + billingSource;
        try {
            reconcileDiffRepo.insertIgnore(
                    diffKey,
                    diffType,
                    route.getAkCode(),
                    month,
                    processData.getRequestId(),
                    actualCents,
                    actualCents,
                    BigDecimal.ZERO,
                    QuotaReconcileDiffRepo.STATUS_OPEN,
                    detail);
            log.warn("Recorded quota reconcile alert: diffType={}, diffKey={}, akCode={}, actualCents={}",
                    diffType, diffKey, route.getAkCode(), actualCents);
        } catch (RuntimeException e) {
            log.error("Failed to persist quota reconcile alert: diffType={}, requestId={}, akCode={}",
                    diffType, processData.getRequestId(), route.getAkCode(), e);
        }
    }

    protected static QuotaCommitRequest buildCommitRequest(QuotaRouteDecision route,
            EndpointProcessData processData,
            String month,
            long actualMicroCents,
            String billingSource) {
        return QuotaCommitRequest.builder()
                .route(route)
                .requestId(processData.getRequestId())
                .month(month)
                .actualMicroCents(actualMicroCents)
                .billingSource(billingSource)
                .endpoint(processData.getEndpoint())
                .model(processData.getModel())
                .channelCode(processData.getChannelCode())
                .build();
    }

    protected static QuotaCancelRequest buildCancelRequest(QuotaRouteDecision route,
            EndpointProcessData processData,
            String month) {
        return QuotaCancelRequest.builder()
                .route(route)
                .requestId(processData.getRequestId())
                .month(month)
                .zombie(false)
                .nowMs(System.currentTimeMillis())
                .build();
    }

    protected static QuotaDirectCommitRequest buildDirectCommitRequest(QuotaRouteDecision route,
            EndpointProcessData processData,
            String month,
            long actualMicroCents,
            String billingSource) {
        return QuotaDirectCommitRequest.builder()
                .route(route)
                .requestId(processData.getRequestId())
                .month(month)
                .actualMicroCents(actualMicroCents)
                .billingSource(billingSource)
                .endpoint(processData.getEndpoint())
                .model(processData.getModel())
                .channelCode(processData.getChannelCode())
                .build();
    }

    protected static boolean hasResponseError(EndpointProcessData processData) {
        OpenapiResponse response = processData.getResponse();
        return response != null && response.getError() != null;
    }

    protected static CompletionResponse asCompletionResponse(EndpointProcessData processData) {
        OpenapiResponse response = processData.getResponse();
        return response instanceof CompletionResponse ? (CompletionResponse) response : null;
    }

    protected static void markEnforceSettled(EndpointProcessData processData, BigDecimal costCents, CostDetails costDetails) {
        processData.setCost(costCents == null ? BigDecimal.ZERO : costCents);
        processData.setCostDetails(costDetails);
        processData.setQuotaSettled(true);
    }

    protected static final class CostCalculationResult {
        static final CostCalculationResult ZERO = new CostCalculationResult(BigDecimal.ZERO, null);

        private final BigDecimal costCents;
        private final CostDetails costDetails;

        CostCalculationResult(BigDecimal costCents, CostDetails costDetails) {
            this.costCents = costCents == null ? BigDecimal.ZERO : costCents;
            this.costDetails = costDetails;
        }

        public BigDecimal getCostCents() {
            return costCents;
        }

        public CostDetails getCostDetails() {
            return costDetails;
        }

        public long toSettlementMicroCents() {
            return QuotaAmountConverter.centsToMicroCentsForSettlement(costCents);
        }
    }
}
