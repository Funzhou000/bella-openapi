package com.ke.bella.openapi.billing.quota;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.YearMonth;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Pattern;

import org.apache.commons.lang3.StringUtils;
import org.redisson.api.RStream;
import org.redisson.api.RedissonClient;
import org.redisson.api.StreamGroup;
import org.redisson.api.StreamInfo;
import org.redisson.api.StreamMessageId;
import org.redisson.client.RedisException;
import org.redisson.client.codec.StringCodec;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.ke.bella.openapi.db.repo.ApikeyCostLedgerRepo;
import com.ke.bella.openapi.db.repo.ApikeyCostRepo;
import com.ke.bella.openapi.db.repo.BillingOutboxRepo;
import com.ke.bella.openapi.db.repo.QuotaReconcileDiffRepo;
import com.ke.bella.openapi.tables.pojos.ApikeyMonthCostDB;

import lombok.extern.slf4j.Slf4j;

/**
 * 三层在线不停机对账与幂等补账服务（对齐 RFC-001 V1.1 §6.3 & §7.4）。
 * <p>
 * 后台定时任务默认通过 {@code bella.quota.billing.reconcile.enabled=false} 关闭；
 * 开启后不受全局 {@code mode == OFF} 回滚开关影响。
 */
@Slf4j
@Component
public class QuotaReconcileService {

    public static final String BILLING_SOURCE_RECONCILE_BACKFILL = "RECONCILE_BACKFILL";
    public static final String COMMIT_TYPE_RECONCILE_COMPENSATED = "RECONCILE_COMPENSATED";

    private static final int MAX_LEN_DIFF_KEY = 128;
    private static final int MAX_LEN_REQUEST_ID = 64;
    private static final int MAX_LEN_AK_CODE = 64;
    private static final int MAX_LEN_ENDPOINT = 64;
    private static final int MAX_LEN_MODEL = 64;
    private static final int MAX_LEN_CHANNEL_CODE = 64;
    private static final Pattern MONTH_PATTERN = Pattern.compile("^\\d{4}-(0[1-9]|1[0-2])$");
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    private final RedissonClient redissonClient;
    private final RedisQuotaLedgerService ledgerService;
    private final ApikeyCostLedgerRepo ledgerRepo;
    private final ApikeyCostRepo apikeyCostRepo;
    private final BillingOutboxRepo outboxRepo;
    private final QuotaReconcileDiffRepo reconcileDiffRepo;
    private final QuotaAkParentResolver akParentResolver;
    private final QuotaBillingProperties properties;
    private final TransactionTemplate transactionTemplate;
    private final Clock clock;
    private final QuotaMetricsRecorder metricsRecorder;

    @Autowired
    public QuotaReconcileService(RedissonClient redissonClient,
            RedisQuotaLedgerService ledgerService,
            ApikeyCostLedgerRepo ledgerRepo,
            ApikeyCostRepo apikeyCostRepo,
            BillingOutboxRepo outboxRepo,
            QuotaReconcileDiffRepo reconcileDiffRepo,
            QuotaAkParentResolver akParentResolver,
            QuotaBillingProperties properties,
            PlatformTransactionManager transactionManager,
            @Autowired(required = false) QuotaMetricsRecorder metricsRecorder) {
        this(redissonClient, ledgerService, ledgerRepo, apikeyCostRepo, outboxRepo,
                reconcileDiffRepo, akParentResolver, properties,
                new TransactionTemplate(transactionManager),
                Clock.systemDefaultZone(),
                metricsRecorder);
    }

    public QuotaReconcileService(RedissonClient redissonClient,
            RedisQuotaLedgerService ledgerService,
            ApikeyCostLedgerRepo ledgerRepo,
            ApikeyCostRepo apikeyCostRepo,
            BillingOutboxRepo outboxRepo,
            QuotaReconcileDiffRepo reconcileDiffRepo,
            QuotaAkParentResolver akParentResolver,
            QuotaBillingProperties properties,
            TransactionTemplate transactionTemplate,
            Clock clock) {
        this(redissonClient, ledgerService, ledgerRepo, apikeyCostRepo, outboxRepo,
                reconcileDiffRepo, akParentResolver, properties, transactionTemplate, clock, null);
    }

    public QuotaReconcileService(RedissonClient redissonClient,
            RedisQuotaLedgerService ledgerService,
            ApikeyCostLedgerRepo ledgerRepo,
            ApikeyCostRepo apikeyCostRepo,
            BillingOutboxRepo outboxRepo,
            QuotaReconcileDiffRepo reconcileDiffRepo,
            QuotaAkParentResolver akParentResolver,
            QuotaBillingProperties properties,
            TransactionTemplate transactionTemplate,
            Clock clock,
            QuotaMetricsRecorder metricsRecorder) {
        if(redissonClient == null) {
            throw new IllegalArgumentException("redissonClient must not be null");
        }
        if(ledgerService == null) {
            throw new IllegalArgumentException("ledgerService must not be null");
        }
        if(ledgerRepo == null) {
            throw new IllegalArgumentException("ledgerRepo must not be null");
        }
        if(apikeyCostRepo == null) {
            throw new IllegalArgumentException("apikeyCostRepo must not be null");
        }
        if(outboxRepo == null) {
            throw new IllegalArgumentException("outboxRepo must not be null");
        }
        if(reconcileDiffRepo == null) {
            throw new IllegalArgumentException("reconcileDiffRepo must not be null");
        }
        if(akParentResolver == null) {
            throw new IllegalArgumentException("akParentResolver must not be null");
        }
        if(properties == null) {
            throw new IllegalArgumentException("properties must not be null");
        }
        if(transactionTemplate == null) {
            throw new IllegalArgumentException("transactionTemplate must not be null");
        }
        if(clock == null) {
            throw new IllegalArgumentException("clock must not be null");
        }
        this.redissonClient = redissonClient;
        this.ledgerService = ledgerService;
        this.ledgerRepo = ledgerRepo;
        this.apikeyCostRepo = apikeyCostRepo;
        this.outboxRepo = outboxRepo;
        this.reconcileDiffRepo = reconcileDiffRepo;
        this.akParentResolver = akParentResolver;
        this.properties = properties;
        this.transactionTemplate = transactionTemplate;
        this.clock = clock;
        this.metricsRecorder = metricsRecorder;
    }

    @Scheduled(fixedDelayString = "${bella.quota.billing.reconcile.interval-ms:3600000}")
    public void scheduledReconcileCurrentMonth() {
        // 遵循 RFC §7.4「只关入口、绝不停后台」：回滚切 mode=OFF 时仍须继续执行对账
        if(!properties.getReconcile().isEnabled()) {
            return;
        }
        String month = YearMonth.now(clock).toString();
        try {
            reconcileInternalLedgerVsSummary(month);
        } catch (Exception e) {
            log.error("Failed Layer 1 internal ledger reconciliation for month={}", month, e);
        }
        try {
            reconcileRedisVsMysql(month);
        } catch (Exception e) {
            log.error("Failed Layer 2 Redis vs MySQL reconciliation for month={}", month, e);
        }
    }

    /**
     * 检查分片 Stream 是否已完全排空（{@code Pending == 0 && Lag == 0}）。
     * <p>
     * 实现契约：
     * <ol>
     *     <li>校验 {@code streamKey} 非空白（违者抛 {@link IllegalArgumentException}）；</li>
     *     <li>通过 {@code redissonClient.getStream(streamKey, StringCodec.INSTANCE)} 检查 {@code !stream.isExists()}，
     *         若不存在直接返回 {@link StreamDrainStatus#drainedEmpty()}；</li>
     *     <li><b>严格顺序：先调用 {@code stream.listGroups()}，再调用 {@code stream.getInfo()}</b>
     *         （防止读取间隙新 {@code XADD} 导致漏判在途；捕获 {@link org.redisson.client.RedisException}
     *         中消息小写包含 {@code "no such key"} 时返回 {@link StreamDrainStatus#drainedEmpty()}）；</li>
     *     <li>在 {@code groups} 中查找名称等于 {@code properties.getStream().getGroupName()} 的 {@code StreamGroup}：
     *         <ul>
     *             <li>{@code targetGroup == null}：若 {@code info.getLength() == 0} 返回 {@link StreamDrainStatus#drainedEmpty()}，
     *                 否则返回 {@code StreamDrainStatus.inFlight(0, info.getLength(), info.getLastGeneratedId(), null, "group_not_created_with_entries")}；</li>
     *             <li>{@code targetGroup.getPending() > 0}：返回
     *                 {@code StreamDrainStatus.inFlight(pending, length, lastGen, lastDel, "pending_not_zero")}；</li>
     *             <li>{@code info.getLength() == 0}：返回 {@code StreamDrainStatus.drained(0, lastGen, lastDel)}；</li>
     *             <li>{@code compareStreamIds(lastGen, lastDel) > 0}：返回
     *                 {@code StreamDrainStatus.inFlight(0, length, lastGen, lastDel, "lag_not_zero")}；</li>
     *             <li>否则返回 {@code StreamDrainStatus.drained(length, lastGen, lastDel)}。</li>
     *         </ul>
     *     </li>
     * </ol>
     */
    public StreamDrainStatus inspectStreamDrain(String streamKey) {
        if(StringUtils.isBlank(streamKey)) {
            throw new IllegalArgumentException("streamKey must not be blank");
        }
        RStream<String, String> stream = redissonClient.getStream(streamKey, StringCodec.INSTANCE);
        if(!stream.isExists()) {
            recordStreamPendingMetric(streamKey, 0L);
            return StreamDrainStatus.drainedEmpty();
        }

        // 严格读序：先 listGroups() 后 getInfo()，确保间隙内新 XADD 会被 lastGeneratedId > lastDeliveredId 保守捕获
        List<StreamGroup> groups;
        StreamInfo<String, String> info;
        try {
            groups = stream.listGroups();
            info = stream.getInfo();
        } catch (RedisException e) {
            String msg = e.getMessage() == null ? "" : e.getMessage().toLowerCase();
            if(msg.contains("no such key")) {
                recordStreamPendingMetric(streamKey, 0L);
                return StreamDrainStatus.drainedEmpty();
            }
            throw e;
        }
        if(info == null) {
            recordStreamPendingMetric(streamKey, 0L);
            return StreamDrainStatus.drainedEmpty();
        }

        String groupName = properties.getStream().getGroupName();
        StreamGroup targetGroup = null;
        if(groups != null) {
            for(StreamGroup group : groups) {
                if(groupName.equals(group.getName())) {
                    targetGroup = group;
                    break;
                }
            }
        }

        int length = info.getLength();
        StreamMessageId lastGen = info.getLastGeneratedId();
        if(targetGroup == null) {
            recordStreamPendingMetric(streamKey, 0L);
            // 消费组尚未创建但 Stream 已有消息时，绝不能误判为已排空
            if(length == 0) {
                return StreamDrainStatus.drainedEmpty();
            }
            return StreamDrainStatus.inFlight(0, length, lastGen, null, "group_not_created_with_entries");
        }

        int pending = targetGroup.getPending();
        recordStreamPendingMetric(streamKey, pending);
        StreamMessageId lastDel = targetGroup.getLastDeliveredId();
        if(pending > 0) {
            return StreamDrainStatus.inFlight(pending, length, lastGen, lastDel, "pending_not_zero");
        }
        if(length == 0) {
            return StreamDrainStatus.drained(0, lastGen, lastDel);
        }
        if(compareStreamIds(lastGen, lastDel) > 0) {
            return StreamDrainStatus.inFlight(0, length, lastGen, lastDel, "lag_not_zero");
        }
        return StreamDrainStatus.drained(length, lastGen, lastDel);
    }

    /**
     * 第 1 层：内账自洽校验（{@code SUM(apikey_cost_ledger.actual_amount)} vs {@code apikey_month_cost.amount}）。
     * <p>
     * 实现契约：
     * <ol>
     *     <li>校验 {@code validMonth = requireValidMonth(month)}；</li>
     *     <li>加载 {@code ledgerSums = ledgerRepo.sumActualAmountByMonthGroupedByAk(validMonth)}
     *         与 {@code summaryRows = apikeyCostRepo.listByMonth(validMonth)} 并转入 {@code Map<String, BigDecimal> summaryMap}；</li>
     *     <li>取两者 AK 编码的并集（{@code new TreeSet<>()}），保证双向捕获缺行与脏多行；</li>
     *     <li>逐 AK 对比 {@code expected = ledgerSums.getOrDefault(ak, BigDecimal.ZERO)} 与
     *         {@code actual = summaryMap.getOrDefault(ak, BigDecimal.ZERO)}，计算 {@code diff = expected.subtract(actual)}：
     *         <ul>
     *             <li>{@code diff.compareTo(BigDecimal.ZERO) == 0}：累加 {@code matchedAks}；</li>
     *             <li>否则：累加 {@code diffAks}，构造
     *                 {@code diffKey = buildReconcileDiffKey(LocalDate.now(clock), validMonth, ak, QuotaReconcileDiffRepo.DIFF_TYPE_LEDGER_SUMMARY_DIFF)}，
     *                 幂等调用 {@code reconcileDiffRepo.insertIgnore(..., STATUS_OPEN, detail)}（返回 {@code true} 累加 {@code diffsRecorded}），
     *                 打 {@code log.error("[P0-RECONCILE] ...")} 并加入 {@code diffs} 列表。</li>
     *         </ul>
     *     </li>
     *     <li><b>严禁静默覆盖 {@code apikey_month_cost}</b>，组装并返回 {@link InternalReconcileResult}。</li>
     * </ol>
     */
    public InternalReconcileResult reconcileInternalLedgerVsSummary(String month) {
        String validMonth = requireValidMonth(month);
        Map<String, BigDecimal> rawLedgerSums = ledgerRepo.sumActualAmountByMonthGroupedByAk(validMonth);
        Map<String, BigDecimal> ledgerSums = rawLedgerSums == null ? Collections.emptyMap() : rawLedgerSums;

        List<ApikeyMonthCostDB> rawSummaryRows = apikeyCostRepo.listByMonth(validMonth);
        List<ApikeyMonthCostDB> summaryRows = rawSummaryRows == null ? Collections.emptyList() : rawSummaryRows;
        Map<String, BigDecimal> summaryMap = new HashMap<>(summaryRows.size());
        for(ApikeyMonthCostDB row : summaryRows) {
            if(row != null && StringUtils.isNotBlank(row.getAkCode())) {
                summaryMap.put(row.getAkCode().trim(), row.getAmount() == null ? BigDecimal.ZERO : row.getAmount());
            }
        }

        // 取两边 AK 并集，双向捕获「流水有但汇总缺行」和「汇总有多余脏行」
        Set<String> allAks = new TreeSet<>(ledgerSums.keySet());
        allAks.addAll(summaryMap.keySet());
        if(allAks.isEmpty()) {
            recordInternalDiffMetric(validMonth, 0L);
            return InternalReconcileResult.empty(validMonth);
        }

        LocalDate runDate = LocalDate.now(clock);
        int matchedAks = 0;
        int diffAks = 0;
        int diffsRecorded = 0;
        List<InternalReconcileResult.AkDiffDetail> diffs = new ArrayList<>();

        for(String akCode : allAks) {
            BigDecimal expected = ledgerSums.getOrDefault(akCode, BigDecimal.ZERO);
            if(expected == null) {
                expected = BigDecimal.ZERO;
            }
            BigDecimal actual = summaryMap.getOrDefault(akCode, BigDecimal.ZERO);
            if(actual == null) {
                actual = BigDecimal.ZERO;
            }
            BigDecimal diff = expected.subtract(actual);
            if(diff.compareTo(BigDecimal.ZERO) == 0) {
                matchedAks++;
                continue;
            }

            diffAks++;
            String diffKey = buildReconcileDiffKey(runDate, validMonth, akCode,
                    QuotaReconcileDiffRepo.DIFF_TYPE_LEDGER_SUMMARY_DIFF);
            String detail = "ledgerSumCents=" + expected.toPlainString()
                    + ", monthCostCents=" + actual.toPlainString()
                    + ", diffCents=" + diff.toPlainString();
            // 内账差异属 P0 资金红线：只告警并落 OPEN 工单，绝不静默覆写 apikey_month_cost
            boolean inserted = reconcileDiffRepo.insertIgnore(
                    diffKey,
                    QuotaReconcileDiffRepo.DIFF_TYPE_LEDGER_SUMMARY_DIFF,
                    akCode,
                    validMonth,
                    "",
                    expected,
                    actual,
                    diff,
                    QuotaReconcileDiffRepo.STATUS_OPEN,
                    detail);
            if(inserted) {
                diffsRecorded++;
            }
            log.error("[P0-RECONCILE] Internal ledger vs summary mismatch: month={}, akCode={}, expected={}, actual={}, diff={}, diffKey={}",
                    validMonth, akCode, expected, actual, diff, diffKey);
            diffs.add(InternalReconcileResult.AkDiffDetail.builder()
                    .akCode(akCode)
                    .expectedCents(expected)
                    .actualCents(actual)
                    .diffCents(diff)
                    .diffKey(diffKey)
                    .build());
        }

        recordInternalDiffMetric(validMonth, diffAks);
        return InternalReconcileResult.builder()
                .month(validMonth)
                .checkedAks(allAks.size())
                .matchedAks(matchedAks)
                .diffAks(diffAks)
                .diffsRecorded(diffsRecorded)
                .diffs(diffs)
                .build();
    }

    private void recordInternalDiffMetric(String month, long diffAks) {
        if(metricsRecorder != null) {
            metricsRecorder.recordReconcileInternalDiff(month, diffAks);
        }
    }

    private void recordStreamPendingMetric(String streamKey, long pending) {
        if(metricsRecorder != null) {
            metricsRecorder.recordStreamPendingForKey(streamKey, pending);
        }
    }

    /**
     * 熔断阈值判定：采用纯 {@link BigDecimal} 乘法防止除零与浮点精度误差。
     * <p>
     * 实现契约：
     * <ol>
     *     <li>校验 {@code mysqlUsedCents != null && mysqlUsedCents.signum() >= 0}、
     *         {@code absDeltaCents != null && absDeltaCents.signum() >= 0}（违者抛 {@link IllegalArgumentException}）；</li>
     *     <li>读取 {@code maxCents = properties.getReconcile().getEffectiveMaxAutoFixCents()} 与
     *         {@code maxRatio = properties.getReconcile().getEffectiveMaxAutoFixRatio()}；</li>
     *     <li>当且仅当 {@code absDeltaCents.compareTo(maxCents) <= 0 && absDeltaCents.compareTo(mysqlUsedCents.multiply(maxRatio)) <= 0}
     *         时返回 {@code true}（当 {@code mysqlUsedCents == 0 && absDeltaCents > 0} 时天然返回 {@code false} 触发熔断）。</li>
     * </ol>
     */
    public boolean isWithinAutoFixThreshold(BigDecimal mysqlUsedCents, BigDecimal absDeltaCents) {
        if(mysqlUsedCents == null || mysqlUsedCents.signum() < 0) {
            throw new IllegalArgumentException("mysqlUsedCents must be non-null and non-negative, got: " + mysqlUsedCents);
        }
        if(absDeltaCents == null || absDeltaCents.signum() < 0) {
            throw new IllegalArgumentException("absDeltaCents must be non-null and non-negative, got: " + absDeltaCents);
        }
        BigDecimal maxCents = properties.getReconcile().getEffectiveMaxAutoFixCents();
        BigDecimal maxRatio = properties.getReconcile().getEffectiveMaxAutoFixRatio();
        // 使用乘法避免 mysqlUsedCents == 0 时的除零风险与小数舍入误差
        return absDeltaCents.compareTo(maxCents) <= 0
                && absDeltaCents.compareTo(mysqlUsedCents.multiply(maxRatio)) <= 0;
    }

    /**
     * 第 2 层：账实缓存核对与在途双栅栏安全增量纠偏。
     * <p>
     * 实现契约：
     * <ol>
     *     <li>校验 {@code validMonth = requireValidMonth(month)}；查询 {@code summaryRows = apikeyCostRepo.listByMonth(validMonth)}，
     *         若为空返回 {@link CacheReconcileResult#empty(String)}；</li>
     *     <li>收集全部 {@code akCode} 调用 {@code akParentResolver.resolveParentCodes(akCodes)}，
     *         按 {@code rootAkCode = parent.isEmpty() ? akCode : parent} 与
     *         {@code QuotaRouteResolver.computeShard(rootAkCode, properties.getEffectiveShardCount())}
     *         分组到 {@code TreeMap<Integer, List<ApikeyMonthCostDB>>}；</li>
     *     <li>逐分片处理：
     *         <ul>
     *             <li>构造 {@code hashTag = "{q:" + shard + "}"} 与 {@code streamKey = QuotaRedisKeys.commitStreamKey(hashTag, false)}；</li>
     *             <li><b>前置栅栏</b>：{@code StreamDrainStatus before = inspectStreamDrain(streamKey)}；
     *                 若 {@code !before.isDrained()} 则 {@code shardsSkippedInFlight++} 并跳过整片；否则 {@code shardsChecked++}；</li>
     *             <li>逐 AK 处理（单 AK 捕获 {@link RuntimeException} 累加 {@code failed} 打 ERROR 不阻塞后续 AK）：
     *                 <ol>
     *                     <li>调 {@code ledgerService.readBalanceIfPresent(hashTag, validMonth, akCode, false)}；
     *                         若返回 {@code null} 则 {@code aksSkippedKeyMissing++} 跳过（绝不冷启动/建脏 Key）；否则 {@code aksChecked++}；</li>
     *                     <li>先用列表 {@code row.getAmount()} 粗比差额（{@code centsToMicroCentsForSettlement(rowAmount) - snap.getUsedMicroCents()}），
     *                         若为 0 则 {@code aksMatched++} 并 {@code continue}；</li>
     *                     <li><b>栅栏内重查最新 MySQL</b>：{@code freshMysqlCents = apikeyCostRepo.queryCost(akCode, validMonth)}（null 视为 {@code ZERO}），
     *                         重算 {@code deltaMicroCents = centsToMicroCentsForSettlement(freshMysqlCents) - snap.getUsedMicroCents()}；
     *                         若重查后为 0 则 {@code aksMatched++} 并 {@code continue}；</li>
     *                     <li><b>后置双栅栏复核</b>：{@code StreamDrainStatus after = inspectStreamDrain(streamKey)}；
     *                         若 {@code !after.isDrained() || !Objects.equals(before.getLastGeneratedId(), after.getLastGeneratedId())}，
     *                         则 {@code aksSkippedInFlightAfterRecheck++} 安全放弃本轮纠偏；</li>
     *                     <li><b>熔断护栏决策</b>：计算 {@code diffCents = QuotaAmountConverter.signedMicroCentsToCents(deltaMicroCents)}、
     *                         {@code absDeltaCents = diffCents.abs()}、{@code redisUsedCents = QuotaAmountConverter.microCentsToCents(snap.getUsedMicroCents())}、
     *                         {@code diffKey = buildReconcileDiffKey(LocalDate.now(clock), validMonth, akCode, QuotaReconcileDiffRepo.DIFF_TYPE_REDIS_MYSQL_DIFF)}：
     *                         <ul>
     *                             <li>命中 {@code isWithinAutoFixThreshold(freshMysqlCents, absDeltaCents)}：
     *                                 调用 {@code ledgerService.adjustUsedIfPresent(hashTag, validMonth, akCode, false, deltaMicroCents)}；
     *                                 若返回 {@code MISSING} 则 {@code aksSkippedKeyMissing++}；
     *                                 否则 {@code aksAutoFixed++} 并幂等写入 {@code REDIS_MYSQL_DIFF(STATUS_AUTO_FIXED)}；</li>
     *                             <li>超阈值触发熔断：<b>严禁修改 Redis</b>，{@code aksFuseTripped++}，
     *                                 幂等写入 {@code REDIS_MYSQL_DIFF(STATUS_OPEN)} 并打 {@code log.error("[RECONCILE-FUSE] ...")}。</li>
     *                         </ul>
     *                     </li>
     *                 </ol>
     *             </li>
     *         </ul>
     *     </li>
     *     <li>组装并返回 {@link CacheReconcileResult}。</li>
     * </ol>
     */
    public CacheReconcileResult reconcileRedisVsMysql(String month) {
        String validMonth = requireValidMonth(month);
        List<ApikeyMonthCostDB> summaryRows = apikeyCostRepo.listByMonth(validMonth);
        if(summaryRows == null || summaryRows.isEmpty()) {
            return CacheReconcileResult.empty(validMonth);
        }

        // 批量解析 parentCode 并按 rootAkCode 计算所属分片 {q:N}
        Set<String> akCodes = new LinkedHashSet<>(summaryRows.size());
        for(ApikeyMonthCostDB row : summaryRows) {
            if(row != null && StringUtils.isNotBlank(row.getAkCode())) {
                akCodes.add(row.getAkCode().trim());
            }
        }
        Map<String, String> rawParentMap = akParentResolver.resolveParentCodes(akCodes);
        Map<String, String> parentMap = rawParentMap == null ? Collections.emptyMap() : rawParentMap;

        int shardCount = properties.getEffectiveShardCount();
        Map<Integer, List<ApikeyMonthCostDB>> rowsByShard = new TreeMap<>();
        for(ApikeyMonthCostDB row : summaryRows) {
            if(row == null || StringUtils.isBlank(row.getAkCode())) {
                continue;
            }
            String akCode = row.getAkCode().trim();
            String parentAk = StringUtils.trimToEmpty(parentMap.get(akCode));
            String rootAkCode = parentAk.isEmpty() ? akCode : parentAk;
            int shard = QuotaRouteResolver.computeShard(rootAkCode, shardCount);
            rowsByShard.computeIfAbsent(shard, ignored -> new ArrayList<>()).add(row);
        }

        LocalDate runDate = LocalDate.now(clock);
        int shardsChecked = 0;
        int shardsSkippedInFlight = 0;
        int aksChecked = 0;
        int aksSkippedKeyMissing = 0;
        int aksMatched = 0;
        int aksAutoFixed = 0;
        int aksFuseTripped = 0;
        int aksSkippedInFlightAfterRecheck = 0;
        int diffsRecorded = 0;
        int failed = 0;

        for(Map.Entry<Integer, List<ApikeyMonthCostDB>> shardEntry : rowsByShard.entrySet()) {
            int shard = shardEntry.getKey();
            String hashTag = "{q:" + shard + "}";
            String streamKey = QuotaRedisKeys.commitStreamKey(hashTag, false);

            // 前置栅栏：分片 Stream 仍有 Pending 或 Lag 时整片跳过，防 In-Flight Skew 误纠；单分片探测异常隔离不阻塞其余分片
            StreamDrainStatus before;
            try {
                before = inspectStreamDrain(streamKey);
            } catch (RuntimeException e) {
                failed++;
                log.error("Failed to inspect stream drain for shard={}, streamKey={}", shard, streamKey, e);
                continue;
            }
            if(!before.isDrained()) {
                shardsSkippedInFlight++;
                log.info("Skip cache reconciliation for in-flight shard={}, streamKey={}, reason={}, pending={}, length={}",
                        shard, streamKey, before.getReason(), before.getPendingCount(), before.getStreamLength());
                continue;
            }
            shardsChecked++;

            for(ApikeyMonthCostDB row : shardEntry.getValue()) {
                String akCode = row.getAkCode().trim();
                try {
                    // 1. 只读探测 Redis 账本，Key 缺失直接跳过（绝不触发冷启动/建脏 Key）
                    QuotaBalanceSnapshot snap = ledgerService.readBalanceIfPresent(hashTag, validMonth, akCode, false);
                    if(snap == null) {
                        aksSkippedKeyMissing++;
                        continue;
                    }
                    aksChecked++;

                    // 2. 先用批量列表快照做粗筛，一致直接跳过避免额外 DB 查询
                    BigDecimal rowAmount = row.getAmount() == null ? BigDecimal.ZERO : row.getAmount();
                    long snapshotDeltaMicroCents = QuotaAmountConverter.centsToMicroCentsForSettlement(rowAmount)
                            - snap.getUsedMicroCents();
                    if(snapshotDeltaMicroCents == 0L) {
                        aksMatched++;
                        continue;
                    }

                    // 3. 栅栏内重查最新 MySQL，排除开场 listByMonth() 之后刚落库的旧快照假差额
                    BigDecimal freshMysqlCents = apikeyCostRepo.queryCost(akCode, validMonth);
                    if(freshMysqlCents == null) {
                        freshMysqlCents = BigDecimal.ZERO;
                    }
                    long deltaMicroCents = QuotaAmountConverter.centsToMicroCentsForSettlement(freshMysqlCents)
                            - snap.getUsedMicroCents();
                    if(deltaMicroCents == 0L) {
                        aksMatched++;
                        continue;
                    }

                    // 4. 后置双栅栏复核：若读窗口内出现新 XADD（lastGeneratedId 变化）或未排空，安全放弃本轮纠偏
                    StreamDrainStatus after = inspectStreamDrain(streamKey);
                    if(!after.isDrained() || !Objects.equals(before.getLastGeneratedId(), after.getLastGeneratedId())) {
                        aksSkippedInFlightAfterRecheck++;
                        log.info("Skip cache fix after post-fence change: shard={}, akCode={}, beforeLastGen={}, afterLastGen={}, afterReason={}",
                                shard, akCode, before.getLastGeneratedId(), after.getLastGeneratedId(), after.getReason());
                        continue;
                    }

                    // 5. 熔断护栏判定：小漂移走 adjust_used.lua（HINCRBY delta）增量修正；超阈值仅落 OPEN 工单绝不改 Redis
                    BigDecimal diffCents = QuotaAmountConverter.signedMicroCentsToCents(deltaMicroCents);
                    BigDecimal absDeltaCents = diffCents.abs();
                    BigDecimal redisUsedCents = QuotaAmountConverter.microCentsToCents(snap.getUsedMicroCents());
                    String diffKey = buildReconcileDiffKey(runDate, validMonth, akCode,
                            QuotaReconcileDiffRepo.DIFF_TYPE_REDIS_MYSQL_DIFF);

                    if(isWithinAutoFixThreshold(freshMysqlCents, absDeltaCents)) {
                        QuotaAdjustResult adjustResult = ledgerService.adjustUsedIfPresent(
                                hashTag, validMonth, akCode, false, deltaMicroCents);
                        if(adjustResult == null || adjustResult.getStatus() == QuotaAdjustResult.Status.MISSING) {
                            aksSkippedKeyMissing++;
                            continue;
                        }
                        aksAutoFixed++;
                        String detail = "action=AUTO_FIXED, shard=" + shard
                                + ", mysqlUsedCents=" + freshMysqlCents.toPlainString()
                                + ", redisUsedCents=" + redisUsedCents.toPlainString()
                                + ", deltaMicroCents=" + deltaMicroCents
                                + ", appliedDeltaMicroCents=" + adjustResult.getAppliedDeltaMicroCents()
                                + ", newUsedMicroCents=" + adjustResult.getNewUsedMicroCents();
                        if(reconcileDiffRepo.insertIgnore(
                                diffKey,
                                QuotaReconcileDiffRepo.DIFF_TYPE_REDIS_MYSQL_DIFF,
                                akCode,
                                validMonth,
                                "",
                                freshMysqlCents,
                                redisUsedCents,
                                diffCents,
                                QuotaReconcileDiffRepo.STATUS_AUTO_FIXED,
                                detail)) {
                            diffsRecorded++;
                        }
                        log.warn("Auto-fixed Redis vs MySQL drift via HINCRBY: month={}, shard={}, akCode={}, deltaMicroCents={}, diffKey={}",
                                validMonth, shard, akCode, deltaMicroCents, diffKey);
                    } else {
                        aksFuseTripped++;
                        String detail = "action=FUSE_TRIPPED, shard=" + shard
                                + ", mysqlUsedCents=" + freshMysqlCents.toPlainString()
                                + ", redisUsedCents=" + redisUsedCents.toPlainString()
                                + ", deltaMicroCents=" + deltaMicroCents
                                + ", maxAutoFixCents=" + properties.getReconcile().getEffectiveMaxAutoFixCents().toPlainString()
                                + ", maxAutoFixRatio=" + properties.getReconcile().getEffectiveMaxAutoFixRatio().toPlainString();
                        if(reconcileDiffRepo.insertIgnore(
                                diffKey,
                                QuotaReconcileDiffRepo.DIFF_TYPE_REDIS_MYSQL_DIFF,
                                akCode,
                                validMonth,
                                "",
                                freshMysqlCents,
                                redisUsedCents,
                                diffCents,
                                QuotaReconcileDiffRepo.STATUS_OPEN,
                                detail)) {
                            diffsRecorded++;
                        }
                        log.error("[RECONCILE-FUSE] Drift exceeds auto-fix threshold, Redis untouched: month={}, shard={}, akCode={}, mysql={}, redis={}, diff={}, diffKey={}",
                                validMonth, shard, akCode, freshMysqlCents, redisUsedCents, diffCents, diffKey);
                    }
                } catch (RuntimeException e) {
                    failed++;
                    log.error("Failed Redis vs MySQL reconciliation for month={}, shard={}, akCode={}",
                            validMonth, shard, akCode, e);
                }
            }
        }

        return CacheReconcileResult.builder()
                .month(validMonth)
                .shardsChecked(shardsChecked)
                .shardsSkippedInFlight(shardsSkippedInFlight)
                .aksChecked(aksChecked)
                .aksSkippedKeyMissing(aksSkippedKeyMissing)
                .aksMatched(aksMatched)
                .aksAutoFixed(aksAutoFixed)
                .aksFuseTripped(aksFuseTripped)
                .aksSkippedInFlightAfterRecheck(aksSkippedInFlightAfterRecheck)
                .diffsRecorded(diffsRecorded)
                .failed(failed)
                .build();
    }

    /**
     * 第 3 层：外账缺失幂等补账接口。
     * <p>
     * 实现契约：
     * <ol>
     *     <li><b>事务外严格参数校验</b>：{@code request != null}；
     *         {@code requestId = requireNonBlankMaxLen(..., MAX_LEN_REQUEST_ID)}、
     *         {@code akCode = requireNonBlankMaxLen(..., MAX_LEN_AK_CODE)}、
     *         {@code parentAkCode = optionalMaxLen(..., MAX_LEN_AK_CODE)}（且不得等于 {@code akCode}）、
     *         {@code month = requireValidMonth(...)}、
     *         {@code endpoint/model/channelCode = optionalMaxLen(..., 64)}、
     *         {@code actualAmountCents != null && signum() >= 0}；</li>
     *     <li>经 {@code actualMicroCents = QuotaAmountConverter.centsToMicroCentsForSettlement(request.getActualAmountCents())}
     *         与 {@code normalizedCents = QuotaAmountConverter.microCentsToCents(actualMicroCents)} 实现 MySQL/Redis 1:1 精度对齐；</li>
     *     <li><b>单 MySQL 本地事务</b>（{@code transactionTemplate.execute(...)}）：
     *         <ul>
     *             <li>先调用 {@code ledgerRepo.insertIgnore(requestId, akCode, parentAkCode, month, endpoint, model, channelCode, BigDecimal.ZERO, normalizedCents, BILLING_SOURCE_RECONCILE_BACKFILL, ApikeyCostLedgerRepo.STATUS_RECONCILE_COMPENSATED)}；</li>
     *             <li>若返回 {@code false}：立即返回 {@code ALREADY_EXISTS}（0 累加、0 Outbox、绝不碰 Redis）；</li>
     *             <li>若返回 {@code true}：用局部 {@code TreeMap<AkMonthKey, BigDecimal>} 合并 {@code (akCode, month)}
     *                 与（若 {@code !parentAkCode.isEmpty()}）{@code (parentAkCode, month)}，
     *                 按字典序升序对 {@code delta > 0} 调用 {@code apikeyCostRepo.upsertIncrement(...)} 并计数 {@code updatedMonthRows}；
     *                 同事务写入 {@code outboxRepo.insertIgnore(QuotaCommitStreamConsumer.buildOutboxEventId(requestId), requestId, BillingOutboxRepo.EVENT_TYPE_BILLING_SETTLED, buildBackfillOutboxPayloadJson(...), LocalDateTime.now(clock).truncatedTo(ChronoUnit.SECONDS))}。</li>
     *         </ul>
     *     </li>
     *     <li><b>严格在事务提交成功后</b>，且仅当 {@code ledgerInserted && actualMicroCents > 0L} 时，
     *         计算 {@code rootAkCode = parentAkCode.isEmpty() ? akCode : parentAkCode} 与
     *         {@code hashTag = "{q:" + QuotaRouteResolver.computeShard(rootAkCode, properties.getEffectiveShardCount()) + "}"}，
     *         分别对子 AK 与（若有）父 AK 在独立 {@code try/catch (RuntimeException)} 中调用
     *         {@code ledgerService.adjustUsedIfPresent(hashTag, month, targetAk, false, actualMicroCents)}
     *         （异常仅打 {@code log.warn}，绝不回滚或抛错，交由后续 Layer 2 对账或冷启动回源兜底）；</li>
     *     <li>返回 {@link QuotaBackfillResult}（{@code childRedisAdjusted} / {@code parentRedisAdjusted}
     *         以 {@code result != null && result.isAdjusted()} 判定）。</li>
     * </ol>
     */
    public QuotaBackfillResult compensateMissingBilling(QuotaBackfillRequest request) {
        if(request == null) {
            throw new IllegalArgumentException("backfill request must not be null");
        }
        String requestId = requireNonBlankMaxLen(request.getRequestId(), "requestId", MAX_LEN_REQUEST_ID);
        String akCode = requireNonBlankMaxLen(request.getAkCode(), "akCode", MAX_LEN_AK_CODE);
        String parentAkCode = optionalMaxLen(request.getParentAkCode(), "parentAkCode", MAX_LEN_AK_CODE);
        if(akCode.equals(parentAkCode)) {
            throw new IllegalArgumentException("parentAkCode must not equal akCode: " + akCode);
        }
        String month = requireValidMonth(request.getMonth());
        String endpoint = optionalMaxLen(request.getEndpoint(), "endpoint", MAX_LEN_ENDPOINT);
        String model = optionalMaxLen(request.getModel(), "model", MAX_LEN_MODEL);
        String channelCode = optionalMaxLen(request.getChannelCode(), "channelCode", MAX_LEN_CHANNEL_CODE);
        BigDecimal rawActualCents = request.getActualAmountCents();
        if(rawActualCents == null || rawActualCents.signum() < 0) {
            throw new IllegalArgumentException("actualAmountCents must be non-null and non-negative, got: " + rawActualCents);
        }

        // 先按结算口径转微厘再无损转回 4 位小数分，保证 MySQL 与 Redis 精度 1:1 对齐
        long actualMicroCents = QuotaAmountConverter.centsToMicroCentsForSettlement(rawActualCents);
        BigDecimal normalizedCents = QuotaAmountConverter.microCentsToCents(actualMicroCents);
        boolean hasParent = !parentAkCode.isEmpty();

        // 单 MySQL 本地事务：流水幂等筛重 -> TreeMap 升序累加子/父月汇总 -> 同事务写 Outbox
        BackfillTxResult txResult = transactionTemplate.execute(status -> {
            boolean inserted = ledgerRepo.insertIgnore(
                    requestId,
                    akCode,
                    parentAkCode,
                    month,
                    endpoint,
                    model,
                    channelCode,
                    BigDecimal.ZERO,
                    normalizedCents,
                    BILLING_SOURCE_RECONCILE_BACKFILL,
                    ApikeyCostLedgerRepo.STATUS_RECONCILE_COMPENSATED);
            if(!inserted) {
                return new BackfillTxResult(false, 0, false);
            }

            TreeMap<AkMonthKey, BigDecimal> aggregated = new TreeMap<>();
            aggregated.merge(new AkMonthKey(akCode, month), normalizedCents, BigDecimal::add);
            if(hasParent) {
                aggregated.merge(new AkMonthKey(parentAkCode, month), normalizedCents, BigDecimal::add);
            }

            int updatedMonthRows = 0;
            for(Map.Entry<AkMonthKey, BigDecimal> entry : aggregated.entrySet()) {
                BigDecimal delta = entry.getValue();
                if(delta.compareTo(BigDecimal.ZERO) > 0) {
                    AkMonthKey key = entry.getKey();
                    apikeyCostRepo.upsertIncrement(key.getAkCode(), key.getMonth(), delta);
                    updatedMonthRows++;
                }
            }

            boolean outboxInserted = outboxRepo.insertIgnore(
                    QuotaCommitStreamConsumer.buildOutboxEventId(requestId),
                    requestId,
                    BillingOutboxRepo.EVENT_TYPE_BILLING_SETTLED,
                    buildBackfillOutboxPayloadJson(requestId, akCode, parentAkCode, month, normalizedCents, request.getReason()),
                    LocalDateTime.now(clock).truncatedTo(ChronoUnit.SECONDS));

            return new BackfillTxResult(true, updatedMonthRows, outboxInserted);
        });

        if(txResult == null || !txResult.ledgerInserted) {
            return QuotaBackfillResult.builder()
                    .status(QuotaBackfillResult.Status.ALREADY_EXISTS)
                    .requestId(requestId)
                    .ledgerInserted(false)
                    .updatedMonthRows(0)
                    .outboxInserted(false)
                    .childRedisAdjusted(false)
                    .parentRedisAdjusted(false)
                    .build();
        }

        // 严格在 MySQL 事务提交后，仅对已存在的 Redis balKey 执行 HINCRBY +actual 增量同步
        boolean childRedisAdjusted = false;
        boolean parentRedisAdjusted = false;
        if(actualMicroCents > 0L) {
            String rootAkCode = hasParent ? parentAkCode : akCode;
            int shard = QuotaRouteResolver.computeShard(rootAkCode, properties.getEffectiveShardCount());
            String hashTag = "{q:" + shard + "}";
            childRedisAdjusted = syncRedisUsedSafely(hashTag, month, akCode, actualMicroCents, requestId);
            if(hasParent) {
                parentRedisAdjusted = syncRedisUsedSafely(hashTag, month, parentAkCode, actualMicroCents, requestId);
            }
        }

        return QuotaBackfillResult.builder()
                .status(QuotaBackfillResult.Status.COMPENSATED)
                .requestId(requestId)
                .ledgerInserted(true)
                .updatedMonthRows(txResult.updatedMonthRows)
                .outboxInserted(txResult.outboxInserted)
                .childRedisAdjusted(childRedisAdjusted)
                .parentRedisAdjusted(parentRedisAdjusted)
                .build();
    }

    private boolean syncRedisUsedSafely(String hashTag, String month, String targetAk, long deltaMicroCents, String requestId) {
        try {
            QuotaAdjustResult result = ledgerService.adjustUsedIfPresent(hashTag, month, targetAk, false, deltaMicroCents);
            return result != null && result.isAdjusted();
        } catch (RuntimeException e) {
            // MySQL 真相源已提交：Redis 同步闪断仅打 WARN 不回滚，留给后续 Layer 2 对账或冷启动回源兜底
            log.warn("Failed to sync Redis used after backfill commit (will be reconciled by Layer 2): requestId={}, targetAk={}, month={}, deltaMicroCents={}",
                    requestId, targetAk, month, deltaMicroCents, e);
            return false;
        }
    }

    private static final class BackfillTxResult {
        private final boolean ledgerInserted;
        private final int updatedMonthRows;
        private final boolean outboxInserted;

        private BackfillTxResult(boolean ledgerInserted, int updatedMonthRows, boolean outboxInserted) {
            this.ledgerInserted = ledgerInserted;
            this.updatedMonthRows = updatedMonthRows;
            this.outboxInserted = outboxInserted;
        }
    }

    /**
     * 比较两个 Redis {@link StreamMessageId}（Redisson 3.17.7 中该类未实现 {@link Comparable}）。
     * {@code null} 视作 {@code 0-0}。
     */
    public static int compareStreamIds(StreamMessageId a, StreamMessageId b) {
        long a0 = a == null ? 0L : a.getId0();
        long a1 = a == null ? 0L : a.getId1();
        long b0 = b == null ? 0L : b.getId0();
        long b1 = b == null ? 0L : b.getId1();
        int cmp = Long.compare(a0, b0);
        return cmp != 0 ? cmp : Long.compare(a1, b1);
    }

    /**
     * 构造符合 {@code quota_reconcile_diff.uk_diff_key VARCHAR(128)} 约束的对账幂等工单键。
     */
    public static String buildReconcileDiffKey(LocalDate runDate, String month, String akCode, String diffType) {
        String prefix = runDate + ":" + month + ":";
        String suffix = ":" + diffType;
        String candidate = prefix + akCode + suffix;
        if(candidate.length() <= MAX_LEN_DIFF_KEY) {
            return candidate;
        }
        int remaining = MAX_LEN_DIFF_KEY - prefix.length() - suffix.length();
        String hashed = sha256Hex(akCode);
        String compactAk = remaining > 0 ? hashed.substring(0, Math.min(remaining, hashed.length())) : hashed.substring(0, 16);
        String result = prefix + compactAk + suffix;
        return result.length() <= MAX_LEN_DIFF_KEY ? result : hashed.substring(0, Math.min(MAX_LEN_DIFF_KEY, hashed.length()));
    }

    protected static String buildBackfillOutboxPayloadJson(String requestId,
            String akCode,
            String parentAkCode,
            String month,
            BigDecimal actualCents,
            String reason) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("requestId", requestId);
        payload.put("akCode", akCode);
        payload.put("parentAkCode", parentAkCode);
        payload.put("month", month);
        payload.put("frozenAmount", BigDecimal.ZERO.setScale(4).toPlainString());
        payload.put("actualAmount", actualCents.toPlainString());
        payload.put("commitType", COMMIT_TYPE_RECONCILE_COMPENSATED);
        payload.put("billingSource", BILLING_SOURCE_RECONCILE_BACKFILL);
        payload.put("reason", StringUtils.defaultString(reason));
        try {
            return OBJECT_MAPPER.writeValueAsString(payload);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize backfill Outbox payload for requestId=" + requestId, e);
        }
    }

    protected static String requireValidMonth(String month) {
        if(StringUtils.isBlank(month)) {
            throw new IllegalArgumentException("month must not be blank");
        }
        String trimmed = month.trim();
        if(!MONTH_PATTERN.matcher(trimmed).matches()) {
            throw new IllegalArgumentException("month must match yyyy-MM, got: " + month);
        }
        return trimmed;
    }

    protected static String requireNonBlankMaxLen(String value, String fieldName, int maxLen) {
        if(StringUtils.isBlank(value)) {
            throw new IllegalArgumentException(fieldName + " must not be blank");
        }
        String trimmed = value.trim();
        if(trimmed.length() > maxLen) {
            throw new IllegalArgumentException(fieldName + " length exceeds " + maxLen + ": " + trimmed.length());
        }
        return trimmed;
    }

    protected static String optionalMaxLen(String value, String fieldName, int maxLen) {
        if(StringUtils.isBlank(value)) {
            return "";
        }
        String trimmed = value.trim();
        if(trimmed.length() > maxLen) {
            throw new IllegalArgumentException(fieldName + " length exceeds " + maxLen + ": " + trimmed.length());
        }
        return trimmed;
    }

    private static String sha256Hex(String input) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] digest = md.digest(input.getBytes(StandardCharsets.UTF_8));
            StringBuilder sb = new StringBuilder(digest.length * 2);
            for(byte b : digest) {
                sb.append(Character.forDigit((b >> 4) & 0xF, 16));
                sb.append(Character.forDigit(b & 0xF, 16));
            }
            return sb.toString();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 algorithm not available", e);
        }
    }
}
