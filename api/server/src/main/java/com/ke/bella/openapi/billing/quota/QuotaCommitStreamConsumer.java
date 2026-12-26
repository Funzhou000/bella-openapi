package com.ke.bella.openapi.billing.quota;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.LocalDateTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import org.redisson.api.RStream;
import org.redisson.api.RedissonClient;
import org.redisson.api.StreamGroup;
import org.redisson.api.StreamMessageId;
import org.redisson.api.stream.StreamReadGroupArgs;
import org.redisson.client.RedisBusyException;
import org.redisson.client.RedisException;
import org.redisson.client.codec.StringCodec;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import com.ke.bella.openapi.db.repo.ApikeyCostLedgerRepo;
import com.ke.bella.openapi.db.repo.ApikeyCostRepo;
import com.ke.bella.openapi.db.repo.BillingOutboxRepo;

import lombok.extern.slf4j.Slf4j;

/**
 * Redis Stream 结算流水微批消费者（第 2 棒：Redis Stream → MySQL 事务 → 提交后 XACK）。
 * <p>
 * 后台定时轮询默认通过 {@code bella.quota.billing.stream.consumer-enabled=false} 关闭，
 * 确保 PR-3 阶段对现有网关运行零侵入。
 */
@Slf4j
@Component
public class QuotaCommitStreamConsumer {

    private static final String OUTBOX_EVENT_ID_PREFIX = "bs:";
    private static final int MAX_OUTBOX_EVENT_ID_LEN = 64;

    private final RedissonClient redissonClient;
    private final QuotaBillingProperties properties;
    private final ApikeyCostLedgerRepo ledgerRepo;
    private final ApikeyCostRepo apikeyCostRepo;
    private final BillingOutboxRepo outboxRepo;
    private final TransactionTemplate transactionTemplate;
    private final Clock clock;
    private final String consumerName;
    private final Set<String> initializedStreams = ConcurrentHashMap.newKeySet();

    @Autowired
    public QuotaCommitStreamConsumer(RedissonClient redissonClient,
            QuotaBillingProperties properties,
            ApikeyCostLedgerRepo ledgerRepo,
            ApikeyCostRepo apikeyCostRepo,
            BillingOutboxRepo outboxRepo,
            PlatformTransactionManager transactionManager) {
        this(redissonClient, properties, ledgerRepo, apikeyCostRepo, outboxRepo,
                new TransactionTemplate(transactionManager),
                Clock.systemDefaultZone(),
                "quota-consumer-" + UUID.randomUUID().toString().replace("-", "").substring(0, 8));
    }

    public QuotaCommitStreamConsumer(RedissonClient redissonClient,
            QuotaBillingProperties properties,
            ApikeyCostLedgerRepo ledgerRepo,
            ApikeyCostRepo apikeyCostRepo,
            BillingOutboxRepo outboxRepo,
            TransactionTemplate transactionTemplate,
            Clock clock,
            String consumerName) {
        this.redissonClient = redissonClient;
        this.properties = properties;
        this.ledgerRepo = ledgerRepo;
        this.apikeyCostRepo = apikeyCostRepo;
        this.outboxRepo = outboxRepo;
        this.transactionTemplate = transactionTemplate;
        this.clock = clock;
        this.consumerName = consumerName;
    }

    /**
     * 幂等创建消费组。
     * <p>
     * 必须显式指定 {@link StreamMessageId#ALL}（{@code 0-0} + {@code MKSTREAM}），
     * 避免 Redisson {@code createGroup(group)} 默认使用 {@code NEWEST ($)} 漏掉建组前已入队的历史结算消息。
     * <p>
     * <b>Redisson 3.17.7 避坑</b>：{@code CommandDecoder} 会把 Redis 的 {@code BUSYGROUP} 按前缀 {@code BUSY}
     * 误判为可重试的 {@link RedisBusyException}，触发 3 次 × 1.5s = 4.5s/分片的无意义阻塞重试！
     * 因此对已存在的 Stream 先通过 1 次轻量 {@code XINFO GROUPS} 检查建组状态，避免在重启或稳态轮询时触发 {@code BUSYGROUP}。
     */
    public void ensureGroup(RStream<String, String> stream) {
        String group = groupName();
        if(hasGroup(stream, group)) {
            return;
        }
        try {
            stream.createGroup(group, StreamMessageId.ALL);
        } catch (RedisBusyException e) {
            // 并发建组冲突，幂等忽略
        } catch (RedisException e) {
            if(e.getMessage() != null && e.getMessage().contains("BUSYGROUP")) {
                return;
            }
            throw e;
        }
    }

    private boolean hasGroup(RStream<String, String> stream, String group) {
        try {
            List<StreamGroup> groups = stream.listGroups();
            if(groups == null || groups.isEmpty()) {
                return false;
            }
            for(StreamGroup existing : groups) {
                if(group.equals(existing.getName())) {
                    return true;
                }
            }
            return false;
        } catch (RedisException e) {
            String msg = e.getMessage() == null ? "" : e.getMessage().toLowerCase();
            if(msg.contains("no such key")) {
                return false;
            }
            throw e;
        }
    }

    public QuotaCommitBatchResult consumeShardOnce(int shard) {
        String streamKey = QuotaRedisKeys.commitStreamKey("{q:" + shard + "}", false);
        return consumeStreamOnce(streamKey, consumerName, properties.getStream().getBatchSize());
    }

    public QuotaCommitBatchResult consumeStreamOnce(String streamKey, String consumer, int batchSize) {
        RStream<String, String> stream = redissonClient.getStream(streamKey, StringCodec.INSTANCE);
        String cacheKey = streamKey + "|" + groupName();
        if(!initializedStreams.contains(cacheKey)) {
            ensureGroup(stream);
            initializedStreams.add(cacheKey);
        }
        Map<StreamMessageId, Map<String, String>> rawEntries;
        try {
            rawEntries = stream.readGroup(
                    groupName(),
                    consumer,
                    StreamReadGroupArgs.neverDelivered().count(batchSize));
        } catch (RedisException e) {
            String msg = e.getMessage() == null ? "" : e.getMessage().toLowerCase();
            if(msg.contains("nogroup") || msg.contains("no such key")) {
                // Stream 或消费组在运行期被清理/重启重建时自动自愈
                initializedStreams.remove(cacheKey);
                ensureGroup(stream);
                initializedStreams.add(cacheKey);
                rawEntries = stream.readGroup(
                        groupName(),
                        consumer,
                        StreamReadGroupArgs.neverDelivered().count(batchSize));
            } else {
                throw e;
            }
        }
        if(rawEntries == null || rawEntries.isEmpty()) {
            return QuotaCommitBatchResult.empty();
        }
        return processEntries(streamKey, rawEntries, true);
    }

    public QuotaCommitBatchResult processEntries(String streamKey, Map<StreamMessageId, Map<String, String>> rawEntries) {
        return processEntries(streamKey, rawEntries, true);
    }

    /**
     * 在单一 MySQL 本地事务内完成「流水筛重 → {@link java.util.TreeMap} 升序父子双聚合 → 月汇总原子累加 → Outbox 入箱」，
     * 并严格在事务提交成功后执行 {@code XACK}。
     * <p>
     * 实现契约：
     * <ol>
     *     <li>若 {@code rawEntries == null || rawEntries.isEmpty()}，返回 {@link QuotaCommitBatchResult#empty()}；</li>
     *     <li>事务外逐条调用 {@link QuotaCommitStreamMessage#parse(StreamMessageId, Map)}：
     *         捕获 {@link IllegalArgumentException} 记录 WARN 并累加 {@code malformed}，<b>不加入</b> {@code validMessages}
     *         （不 {@code XACK} 损坏消息，留给 PEL 恢复任务单独重试至 5 次后转工单，不阻塞同批合法账单）；
     *         若 {@code validMessages.isEmpty()} 则直接返回统计结果（{@code acked = 0}）；</li>
     *     <li>在 {@code transactionTemplate.execute(status -> { ... })} 内：
     *         <ul>
     *             <li>初始化局部 {@code TreeMap<AkMonthKey, BigDecimal> aggregated = new TreeMap<>()}
     *                 与 {@code LocalDateTime now = LocalDateTime.now(clock).truncatedTo(ChronoUnit.SECONDS)}；</li>
     *             <li>逐条调用 {@code ledgerRepo.insertIgnore(...)}；若返回 {@code false} 则累加 {@code duplicated} 并跳过；</li>
     *             <li>仅对首次插入成功（{@code true}）的记录：累加 {@code inserted}，
     *                 经 {@link QuotaCommitStreamMessage#getActualAmountCents()} 转分，
     *                 往 {@code aggregated} 合并 {@code (akCode, month)}；若 {@code msg.hasParentAk()} 为真，
     *                 同时往<b>同一个</b> {@code aggregated} 合并 {@code (parentAkCode, month)}；
     *                 同事务调用 {@code outboxRepo.insertIgnore(buildOutboxEventId(msg.getRequestId()), msg.getRequestId(),
     *                 BillingOutboxRepo.EVENT_TYPE_BILLING_SETTLED, msg.toBillingSettledPayloadJson(), now)}；</li>
     *             <li>按 {@code aggregated.entrySet()} 全局字典序升序遍历，对 {@code delta > 0} 调用
     *                 {@code apikeyCostRepo.upsertIncrement(key.getAkCode(), key.getMonth(), delta)} 并累加 {@code updatedMonthRows}；</li>
     *             <li>返回 {@link TxCommitStats}（若遇 DB 异常自动整批回滚且异常抛出，绝不触发后续 {@code XACK}）。</li>
     *         </ul>
     *     </li>
     *     <li><b>严格在 {@code transactionTemplate.execute(...)} 正常返回（已提交）之后</b>：
     *         若 {@code ackAfterCommit == true}，仅对 {@code validMessages} 的 {@link StreamMessageId} 执行
     *         {@code redissonClient.getStream(streamKey, StringCodec.INSTANCE).ack(groupName(), ackIds)}；</li>
     *     <li>构建并返回 {@link QuotaCommitBatchResult}。</li>
     * </ol>
     */
    public QuotaCommitBatchResult processEntries(String streamKey,
            Map<StreamMessageId, Map<String, String>> rawEntries,
            boolean ackAfterCommit) {
        if(rawEntries == null || rawEntries.isEmpty()) {
            return QuotaCommitBatchResult.empty();
        }

        // 1. 事务外解析并校验：单条坏消息不入 validMessages（也不 XACK），留给 PEL 转毒消息工单
        List<QuotaCommitStreamMessage> validMessages = new ArrayList<>(rawEntries.size());
        int malformed = 0;
        for(Map.Entry<StreamMessageId, Map<String, String>> entry : rawEntries.entrySet()) {
            try {
                validMessages.add(QuotaCommitStreamMessage.parse(entry.getKey(), entry.getValue()));
            } catch (IllegalArgumentException e) {
                malformed++;
                log.warn("Skip malformed quota commit message: streamKey={}, msgId={}, reason={}",
                        streamKey, entry.getKey(), e.getMessage());
            }
        }
        if(validMessages.isEmpty()) {
            return QuotaCommitBatchResult.builder()
                    .fetched(rawEntries.size())
                    .valid(0)
                    .malformed(malformed)
                    .inserted(0)
                    .duplicated(0)
                    .updatedMonthRows(0)
                    .outboxInserted(0)
                    .acked(0)
                    .build();
        }

        // 2. 单一 MySQL 本地事务：插流水筛重 -> TreeMap 父子升序双聚合 -> Outbox 入箱 -> 按序更新月汇总
        TxCommitStats txStats = transactionTemplate.execute(status -> {
            TxCommitStats stats = new TxCommitStats();
            TreeMap<AkMonthKey, BigDecimal> aggregated = new TreeMap<>();
            LocalDateTime now = LocalDateTime.now(clock).truncatedTo(ChronoUnit.SECONDS);

            for(QuotaCommitStreamMessage msg : validMessages) {
                boolean inserted = ledgerRepo.insertIgnore(
                        msg.getRequestId(),
                        msg.getAkCode(),
                        msg.getParentAkCode(),
                        msg.getMonth(),
                        msg.getEndpoint(),
                        msg.getModel(),
                        msg.getChannelCode(),
                        msg.getFrozenAmountCents(),
                        msg.getActualAmountCents(),
                        msg.getBillingSource(),
                        msg.resolveLedgerStatus());
                if(!inserted) {
                    stats.duplicated++;
                    continue;
                }

                stats.inserted++;
                BigDecimal actualCents = msg.getActualAmountCents();
                aggregated.merge(new AkMonthKey(msg.getAkCode(), msg.getMonth()), actualCents, BigDecimal::add);
                if(msg.hasParentAk()) {
                    aggregated.merge(new AkMonthKey(msg.getParentAkCode(), msg.getMonth()), actualCents, BigDecimal::add);
                }

                if(outboxRepo.insertIgnore(
                        buildOutboxEventId(msg.getRequestId()),
                        msg.getRequestId(),
                        BillingOutboxRepo.EVENT_TYPE_BILLING_SETTLED,
                        msg.toBillingSettledPayloadJson(),
                        now)) {
                    stats.outboxInserted++;
                }
            }

            // 按 TreeMap 全局字典序升序加行锁，彻底消除跨月与父子 AK 死锁
            for(Map.Entry<AkMonthKey, BigDecimal> entry : aggregated.entrySet()) {
                BigDecimal delta = entry.getValue();
                if(delta.compareTo(BigDecimal.ZERO) > 0) {
                    AkMonthKey key = entry.getKey();
                    apikeyCostRepo.upsertIncrement(key.getAkCode(), key.getMonth(), delta);
                    stats.updatedMonthRows++;
                }
            }
            return stats;
        });

        // 3. 严格在 MySQL 事务提交成功后，仅对 validMessages 执行 XACK
        int acked = 0;
        if(ackAfterCommit) {
            StreamMessageId[] ackIds = validMessages.stream()
                    .map(QuotaCommitStreamMessage::getMessageId)
                    .toArray(StreamMessageId[]::new);
            acked = (int) redissonClient.getStream(streamKey, StringCodec.INSTANCE)
                    .ack(groupName(), ackIds);
        }

        // 4. 组装统计结果
        return QuotaCommitBatchResult.builder()
                .fetched(rawEntries.size())
                .valid(validMessages.size())
                .malformed(malformed)
                .inserted(txStats == null ? 0 : txStats.inserted)
                .duplicated(txStats == null ? 0 : txStats.duplicated)
                .updatedMonthRows(txStats == null ? 0 : txStats.updatedMonthRows)
                .outboxInserted(txStats == null ? 0 : txStats.outboxInserted)
                .acked(acked)
                .build();
    }

    @Scheduled(fixedDelayString = "${bella.quota.billing.stream.poll-interval-ms:200}")
    public void scheduledConsumeAllShards() {
        // 遵循 RFC 7.4「只关入口、绝不停后台」：回滚切 mode=OFF 时仍须继续排空在途 Stream 小票
        if(!properties.getStream().isConsumerEnabled()) {
            return;
        }
        int shardCount = properties.getEffectiveShardCount();
        for(int shard = 0; shard < shardCount; shard++) {
            try {
                consumeShardOnce(shard);
            } catch (Exception e) {
                log.error("Failed to consume quota commit stream shard={}", shard, e);
            }
        }
    }

    /**
     * 基于 {@code requestId} 构造确定性且长度不超过 64 的 Outbox {@code event_id}。
     */
    public static String buildOutboxEventId(String requestId) {
        String candidate = OUTBOX_EVENT_ID_PREFIX + requestId;
        if(candidate.length() <= MAX_OUTBOX_EVENT_ID_LEN) {
            return candidate;
        }
        return OUTBOX_EVENT_ID_PREFIX + sha256Hex(requestId).substring(0, MAX_OUTBOX_EVENT_ID_LEN - OUTBOX_EVENT_ID_PREFIX.length());
    }

    protected String groupName() {
        return properties.getStream().getGroupName();
    }

    protected String getConsumerName() {
        return consumerName;
    }

    protected static final class TxCommitStats {
        int inserted;
        int duplicated;
        int updatedMonthRows;
        int outboxInserted;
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
