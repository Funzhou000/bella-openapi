package com.ke.bella.openapi.billing.quota;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.apache.commons.lang3.StringUtils;
import org.redisson.api.PendingEntry;
import org.redisson.api.PendingResult;
import org.redisson.api.RStream;
import org.redisson.api.RedissonClient;
import org.redisson.api.StreamGroup;
import org.redisson.api.StreamMessageId;
import org.redisson.api.stream.StreamTrimArgs;
import org.redisson.client.RedisException;
import org.redisson.client.codec.StringCodec;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import com.ke.bella.openapi.db.repo.QuotaReconcileDiffRepo;

import lombok.extern.slf4j.Slf4j;
/**
 * Redis Stream PEL 崩溃恢复、毒消息隔离与 {@code XTRIM MINID} 安全裁剪任务。
 * <p>
 * 后台定时任务默认通过 {@code bella.quota.billing.stream.pel-recovery-enabled=false} 关闭。
 * <p>
 * <b>Redisson 3.17.7 实测坑点：</b>
 * <ul>
 *     <li>{@code RStream.autoClaim} 不返回 {@code deliveryCount}，故采用 {@code listPending + claim} 2-RTT 组合，
 *         同时兼容 Redis 6.0 与 6.2；</li>
 *     <li>{@code PendingEntry.getLastTimeDelivered()} 在 {@code PendingEntryDecoder} 中实际解码自 Redis {@code XPENDING}
 *         的 {@code timesDelivered}（投递次数），并非时间戳——统一经 {@link #extractDeliveryCount(PendingEntry)} 访问。</li>
 * </ul>
 */
@Slf4j
@Component
public class QuotaStreamPelRecoveryTask {

    private static final String POISON_KEY_PREFIX = "POISON:";
    private static final int MAX_DIFF_KEY_LEN = 128;

    @FunctionalInterface
    public interface MessageBatchProcessor {
        QuotaCommitBatchResult process(String streamKey, Map<StreamMessageId, Map<String, String>> entries);
    }

    private final RedissonClient redissonClient;
    private final QuotaBillingProperties properties;
    private final MessageBatchProcessor batchProcessor;
    private final QuotaReconcileDiffRepo reconcileDiffRepo;
    private final String recoveryConsumerName;
    private final QuotaMetricsRecorder metricsRecorder;

    @Autowired
    public QuotaStreamPelRecoveryTask(RedissonClient redissonClient,
            QuotaBillingProperties properties,
            QuotaCommitStreamConsumer consumer,
            QuotaReconcileDiffRepo reconcileDiffRepo,
            @Autowired(required = false) QuotaMetricsRecorder metricsRecorder) {
        this(redissonClient, properties, consumer::processEntries, reconcileDiffRepo,
                "quota-pel-recovery-" + UUID.randomUUID().toString().replace("-", "").substring(0, 8),
                metricsRecorder);
    }

    public QuotaStreamPelRecoveryTask(RedissonClient redissonClient,
            QuotaBillingProperties properties,
            MessageBatchProcessor batchProcessor,
            QuotaReconcileDiffRepo reconcileDiffRepo,
            String recoveryConsumerName) {
        this(redissonClient, properties, batchProcessor, reconcileDiffRepo, recoveryConsumerName, null);
    }

    public QuotaStreamPelRecoveryTask(RedissonClient redissonClient,
            QuotaBillingProperties properties,
            MessageBatchProcessor batchProcessor,
            QuotaReconcileDiffRepo reconcileDiffRepo,
            String recoveryConsumerName,
            QuotaMetricsRecorder metricsRecorder) {
        this.redissonClient = redissonClient;
        this.properties = properties;
        this.batchProcessor = batchProcessor;
        this.reconcileDiffRepo = reconcileDiffRepo;
        this.recoveryConsumerName = recoveryConsumerName;
        this.metricsRecorder = metricsRecorder;
    }

    public QuotaPelRecoveryResult recoverShardOnce(int shard, long minIdleMs) {
        String streamKey = QuotaRedisKeys.commitStreamKey("{q:" + shard + "}", false);
        return recoverStreamOnce(streamKey, recoveryConsumerName, minIdleMs, properties.getStream().getBatchSize());
    }

    /**
     * 扫描指定 Stream 的 PEL，隔离毒消息并接管重投超时未确认消息。
     * <p>
     * 实现契约：
     * <ol>
     *     <li>校验 {@code batchSize > 0}、{@code minIdleMs >= 0}（违者抛 {@link IllegalArgumentException}）；</li>
     *     <li>通过 {@link #listIdlePendingEntries} 获取 {@code idleTime >= minIdleMs} 的 {@link PendingEntry}，
     *         若为空直接返回 {@link QuotaPelRecoveryResult#empty()}；</li>
     *     <li>分区判定：
     *         <ul>
     *             <li>若 {@link #extractDeliveryCount(PendingEntry)} {@code >= maxDeliveryCount}：
     *                 直接调用 {@link #quarantinePoisonMessage}（<b>先幂等写工单再 {@code XACK}</b>），累加 {@code poisoned}；</li>
     *             <li>否则将 {@code id -> preDeliveryCount} 记入 {@code Map}，并将 {@code id} 加入 {@code claimIds}；</li>
     *         </ul>
     *     </li>
     *     <li>若 {@code claimIds} 非空，批量调用
     *         {@code stream.claim(groupName, recoveryConsumerName, minIdleMs, TimeUnit.MILLISECONDS, claimIds...)}
     *         原子过户并取回消息体（Redis 服务端原子将 {@code deliveryCount + 1}）；</li>
     *     <li>对 {@code claimed} 中每条 {@code (id, fields)} <b>逐条</b>调用
     *         {@code batchProcessor.process(streamKey, Collections.singletonMap(id, fields))}（避免单条坏消息连累同批其他消息）：
     *         <ul>
     *             <li>正常返回且 {@code result.getAcked() > 0}：累加 {@code recovered}；</li>
     *             <li>否则（格式损坏未 {@code XACK} 或抛出异常）：累加 {@code failed}，计算
     *                 {@code newDeliveryCount = preDeliveryCounts.getOrDefault(id, 1L) + 1L}，
     *                 若 {@code newDeliveryCount >= maxDeliveryCount}，立即调用 {@link #quarantinePoisonMessage} 并累加 {@code poisoned}；</li>
     *         </ul>
     *     </li>
     *     <li>构建并返回 {@link QuotaPelRecoveryResult}（{@code trimmed} 在此方法中填 {@code 0L}）。</li>
     * </ol>
     */
    public QuotaPelRecoveryResult recoverStreamOnce(String streamKey,
            String recoveryConsumerName,
            long minIdleMs,
            int batchSize) {
        if(StringUtils.isBlank(streamKey)) {
            throw new IllegalArgumentException("streamKey must not be blank");
        }
        if(StringUtils.isBlank(recoveryConsumerName)) {
            throw new IllegalArgumentException("recoveryConsumerName must not be blank");
        }
        if(batchSize <= 0) {
            throw new IllegalArgumentException("batchSize must be positive, got: " + batchSize);
        }
        if(minIdleMs < 0) {
            throw new IllegalArgumentException("minIdleMs must be non-negative, got: " + minIdleMs);
        }

        String groupName = properties.getStream().getGroupName();
        int maxDeliveryCount = properties.getStream().getMaxDeliveryCount();
        RStream<String, String> stream = redissonClient.getStream(streamKey, StringCodec.INSTANCE);

        // 获取空闲的待处理条目
        List<PendingEntry> pendingEntries = listIdlePendingEntries(stream, groupName, minIdleMs, batchSize);
        if(pendingEntries == null || pendingEntries.isEmpty()) {
            if(minIdleMs == 0L && metricsRecorder != null) {
                metricsRecorder.recordStreamPendingForKey(streamKey, 0L);
            }
            return QuotaPelRecoveryResult.empty();
        }

        // 分区与局部统计变量（单例 Bean 必须用局部变量保证线程安全）
        int claimedCount = 0;
        int recovered = 0;
        int poisoned = 0;
        int failed = 0;
        Map<StreamMessageId, Long> preDeliveryCounts = new LinkedHashMap<>();
        List<StreamMessageId> claimIds = new ArrayList<>();
        for(PendingEntry entry : pendingEntries) {
            long deliveryCount = extractDeliveryCount(entry);
            if(deliveryCount >= maxDeliveryCount) {
                quarantinePoisonMessage(stream, streamKey, groupName, entry.getId(), deliveryCount, null,
                        "exceeded maxDeliveryCount=" + maxDeliveryCount);
                poisoned++;
            } else {
                preDeliveryCounts.put(entry.getId(), deliveryCount);
                claimIds.add(entry.getId());
            }
        }

        // XCLAIM 批量原子过户并逐条重放
        if(!claimIds.isEmpty()) {
            Map<StreamMessageId, Map<String, String>> claimed = stream.claim(
                    groupName, recoveryConsumerName, minIdleMs, TimeUnit.MILLISECONDS,
                    claimIds.toArray(new StreamMessageId[0]));
            if(claimed != null && !claimed.isEmpty()) {
                claimedCount = claimed.size();
                for(Map.Entry<StreamMessageId, Map<String, String>> entry : claimed.entrySet()) {
                    StreamMessageId id = entry.getKey();
                    Map<String, String> fields = entry.getValue();
                    boolean success = false;
                    String failReason = null;
                    try {
                        QuotaCommitBatchResult result = batchProcessor.process(streamKey, Collections.singletonMap(id, fields));
                        if(result != null && result.getAcked() > 0) {
                            recovered++;
                            success = true;
                        } else {
                            failReason = (result != null && result.getMalformed() > 0)
                                    ? "malformed stream message"
                                    : "message not acked after recovery";
                        }
                    } catch (RuntimeException e) {
                        failReason = e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
                        log.warn("PEL recovery failed for streamKey={}, msgId={}", streamKey, id, e);
                    }
                    if(!success) {
                        failed++;
                        long newDeliveryCount = preDeliveryCounts.getOrDefault(id, 1L) + 1L;
                        if(newDeliveryCount >= maxDeliveryCount) {
                            quarantinePoisonMessage(stream, streamKey, groupName, id, newDeliveryCount, fields, failReason);
                            poisoned++;
                        }
                    }
                }
            }
        }

        return QuotaPelRecoveryResult.builder()
                .scannedPending(pendingEntries.size())
                .claimed(claimedCount)
                .recovered(recovered)
                .poisoned(poisoned)
                .failed(failed)
                .trimmed(0L)
                .build();
    }

    /**
     * 读取 {@code idleTime >= minIdleMs} 的 PEL 条目（优先 Redis 6.2 {@code IDLE} 参数，Redis 6.0 自动降级为 Java 过滤）。
     */
    public List<PendingEntry> listIdlePendingEntries(RStream<String, String> stream,
            String groupName,
            long minIdleMs,
            int batchSize) {
        try {
            List<PendingEntry> entries = stream.listPending(
                    groupName, StreamMessageId.MIN, StreamMessageId.MAX, minIdleMs, TimeUnit.MILLISECONDS, batchSize);
            return entries == null ? Collections.emptyList() : entries;
        } catch (RedisException e) {
            String msg = e.getMessage() == null ? "" : e.getMessage().toLowerCase();
            if(msg.contains("nogroup") || msg.contains("no such key")) {
                return Collections.emptyList();
            }
            if(msg.contains("syntax") || msg.contains("wrong number of arguments")) {
                List<PendingEntry> fallback = stream.listPending(groupName, StreamMessageId.MIN, StreamMessageId.MAX, batchSize);
                if(fallback == null || fallback.isEmpty()) {
                    return Collections.emptyList();
                }
                List<PendingEntry> filtered = new ArrayList<>();
                for(PendingEntry entry : fallback) {
                    if(entry.getIdleTime() >= minIdleMs) {
                        filtered.add(entry);
                    }
                }
                return filtered;
            }
            throw e;
        }
    }

    /**
     * 提取消息投递次数。
     * <p>
     * <b>避坑说明</b>：Redisson 3.17.7 {@code PendingEntryDecoder} 将 Redis {@code XPENDING} 返回的第 4 个字段
     * {@code timesDelivered}（投递次数）误命名为 {@link PendingEntry#getLastTimeDelivered()}。
     */
    public static long extractDeliveryCount(PendingEntry entry) {
        if(entry == null) {
            throw new IllegalArgumentException("PendingEntry must not be null");
        }
        return entry.getLastTimeDelivered();
    }

    /**
     * 毒消息隔离：<b>严格先幂等写入 {@code quota_reconcile_diff} 工单，再执行 {@code XACK} 移出 PEL</b>。
     */
    public boolean quarantinePoisonMessage(RStream<String, String> stream,
            String streamKey,
            String groupName,
            StreamMessageId id,
            long deliveryCount,
            Map<String, String> payload,
            String reason) {
        Map<String, String> fields = payload;
        if(fields == null) {
            Map<StreamMessageId, Map<String, String>> ranged = stream.range(id, id);
            if(ranged != null && !ranged.isEmpty()) {
                fields = ranged.get(id);
            }
        }

        String requestId = fields == null ? "" : StringUtils.trimToEmpty(fields.get(QuotaCommitStreamMessage.FIELD_REQUEST_ID));
        String akCode = fields == null ? "" : StringUtils.trimToEmpty(fields.get(QuotaCommitStreamMessage.FIELD_AK_CODE));
        String month = fields == null ? "" : StringUtils.trimToEmpty(fields.get(QuotaCommitStreamMessage.FIELD_MONTH));
        BigDecimal actualCents = parseActualCentsSafely(fields == null ? null : fields.get(QuotaCommitStreamMessage.FIELD_ACTUAL_AMT));

        String detail = "stream=" + streamKey
                + ", msgId=" + id
                + ", deliveryCount=" + deliveryCount
                + ", reason=" + StringUtils.defaultString(reason)
                + ", rawFields=" + (fields == null ? "{}" : fields.toString());

        String diffKey = buildPoisonDiffKey(streamKey, id);
        // 严格顺序：先写工单（uk_diff_key 幂等），成功后再 XACK，杜绝毒消息静默蒸发
        reconcileDiffRepo.insertIgnore(
                diffKey,
                QuotaReconcileDiffRepo.DIFF_TYPE_POISON_STREAM_MSG,
                akCode,
                month,
                requestId,
                BigDecimal.ZERO,
                actualCents,
                BigDecimal.ZERO,
                QuotaReconcileDiffRepo.STATUS_OPEN,
                detail);

        long acked = stream.ack(groupName, id);
        log.warn("Quarantined poison stream message: streamKey={}, msgId={}, requestId={}, deliveryCount={}, acked={}, reason={}",
                streamKey, id, requestId, deliveryCount, acked, reason);
        return acked >= 0L;
    }

    public long trimShardSafely(int shard) {
        String streamKey = QuotaRedisKeys.commitStreamKey("{q:" + shard + "}", false);
        return trimStreamSafely(streamKey, false);
    }

    /**
     * 基于消费组已确认安全水位执行 {@code XTRIM MINID}（并辅以大 {@code MAXLEN} 兜底防 OOM）。
     */
    public long trimStreamSafely(String streamKey, boolean exact) {
        RStream<String, String> stream = redissonClient.getStream(streamKey, StringCodec.INSTANCE);
        if(!stream.isExists()) {
            if(metricsRecorder != null) {
                metricsRecorder.recordStreamPendingForKey(streamKey, 0L);
            }
            return 0L;
        }

        String groupName = properties.getStream().getGroupName();
        StreamGroup targetGroup = findGroup(stream, groupName);
        if(targetGroup == null) {
            if(metricsRecorder != null) {
                metricsRecorder.recordStreamPendingForKey(streamKey, 0L);
            }
            return 0L;
        }

        PendingResult pendingInfo;
        try {
            pendingInfo = stream.getPendingInfo(groupName);
        } catch (RedisException e) {
            String msg = e.getMessage() == null ? "" : e.getMessage().toLowerCase();
            if(msg.contains("nogroup") || msg.contains("no such key")) {
                if(metricsRecorder != null) {
                    metricsRecorder.recordStreamPendingForKey(streamKey, 0L);
                }
                return 0L;
            }
            throw e;
        }

        if(pendingInfo != null && metricsRecorder != null) {
            metricsRecorder.recordStreamPendingForKey(streamKey, pendingInfo.getTotal());
        }

        long totalTrimmed = 0L;
        StreamMessageId safeMinId = computeSafeTrimMinId(targetGroup, pendingInfo);
        if(safeMinId != null) {
            int trimLimit = properties.getStream().getTrimLimit();
            if(exact) {
                totalTrimmed += stream.trim(StreamTrimArgs.minId(safeMinId).noLimit());
            } else if(trimLimit > 0) {
                totalTrimmed += stream.trimNonStrict(StreamTrimArgs.minId(safeMinId).limit(trimLimit));
            } else {
                totalTrimmed += stream.trimNonStrict(StreamTrimArgs.minId(safeMinId).noLimit());
            }
        }

        int maxLenFallback = properties.getStream().getTrimMaxLenFallback();
        if(maxLenFallback > 0) {
            totalTrimmed += stream.trimNonStrict(StreamTrimArgs.maxLen(maxLenFallback).noLimit());
        }
        return totalTrimmed;
    }

    /**
     * 计算 {@code XTRIM MINID} 安全水位（删除严格 {@code < minId} 的条目）：
     * <ul>
     *     <li>{@code pending > 0}：取 {@code pendingInfo.getLowestId()}，确保所有未确认在途消息绝不被误删；</li>
     *     <li>{@code pending == 0 && lastDeliveredId != 0-0}：取 {@link #nextStreamId(StreamMessageId)}，安全清空已确认历史消息；</li>
     *     <li>其余情况返回 {@code null}（不裁剪）。</li>
     * </ul>
     */
    public static StreamMessageId computeSafeTrimMinId(StreamGroup group, PendingResult pendingInfo) {
        if(pendingInfo != null && pendingInfo.getTotal() > 0L && pendingInfo.getLowestId() != null) {
            return pendingInfo.getLowestId();
        }
        if(group == null || group.getLastDeliveredId() == null) {
            return null;
        }
        StreamMessageId lastDelivered = group.getLastDeliveredId();
        if(lastDelivered.getId0() == 0L && lastDelivered.getId1() == 0L) {
            return null;
        }
        return nextStreamId(lastDelivered);
    }

    public static StreamMessageId nextStreamId(StreamMessageId id) {
        if(id.getId1() == Long.MAX_VALUE) {
            return new StreamMessageId(id.getId0() + 1L, 0L);
        }
        return new StreamMessageId(id.getId0(), id.getId1() + 1L);
    }

    public static String buildPoisonDiffKey(String streamKey, StreamMessageId id) {
        String raw = POISON_KEY_PREFIX + streamKey + ":" + id;
        if(raw.length() <= MAX_DIFF_KEY_LEN) {
            return raw;
        }
        return POISON_KEY_PREFIX + sha256Hex(streamKey + ":" + id);
    }

    @Scheduled(fixedDelayString = "${bella.quota.billing.stream.pel-interval-ms:15000}")
    public void scheduledRecoverAndTrimAllShards() {
        // 遵循 RFC 7.4「只关入口、绝不停后台」：回滚切 mode=OFF 时仍须继续接管 PEL 并安全裁剪
        if(!properties.getStream().isPelRecoveryEnabled()) {
            return;
        }
        int shardCount = properties.getEffectiveShardCount();
        long minIdleMs = properties.getStream().getPelIdleMs();
        for(int shard = 0; shard < shardCount; shard++) {
            try {
                recoverShardOnce(shard, minIdleMs);
                trimShardSafely(shard);
            } catch (Exception e) {
                log.error("Failed PEL recovery/trim for shard={}", shard, e);
            }
        }
    }

    private StreamGroup findGroup(RStream<String, String> stream, String groupName) {
        List<StreamGroup> groups;
        try {
            groups = stream.listGroups();
        } catch (RedisException e) {
            String msg = e.getMessage() == null ? "" : e.getMessage().toLowerCase();
            if(msg.contains("no such key")) {
                return null;
            }
            throw e;
        }
        if(groups == null || groups.isEmpty()) {
            return null;
        }
        for(StreamGroup group : groups) {
            if(groupName.equals(group.getName())) {
                return group;
            }
        }
        return null;
    }

    private static BigDecimal parseActualCentsSafely(String rawActualAmt) {
        if(StringUtils.isBlank(rawActualAmt)) {
            return BigDecimal.ZERO;
        }
        try {
            long microCents = Long.parseLong(rawActualAmt.trim());
            return QuotaAmountConverter.microCentsToCents(microCents);
        } catch (RuntimeException e) {
            return BigDecimal.ZERO;
        }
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
