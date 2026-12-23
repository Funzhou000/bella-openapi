package com.ke.bella.openapi.db.repo;

import static com.ke.bella.openapi.Tables.BILLING_OUTBOX_EVENT;

import java.time.LocalDateTime;
import java.time.temporal.ChronoUnit;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

import org.apache.commons.lang3.StringUtils;
import org.jooq.DSLContext;
import org.jooq.JSON;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import com.ke.bella.openapi.tables.pojos.BillingOutboxEventDB;
import com.ke.bella.openapi.tables.records.BillingOutboxEventRecord;

/**
 * 计费事务发件箱表（{@code billing_outbox_event}）数据访问层。
 * <p>
 * 支持 MySQL 8.0 {@code FOR UPDATE SKIP LOCKED} 多实例无阻塞抢占，
 * 并通过 {@code status = PROCESSING AND next_retry_at = :claimedLeaseAt} 乐观 CAS
 * 防止租约过期重捞后的 ABA 迟到覆写。所有时间戳统一截断到秒，与表 {@code TIMESTAMP(0)} 精度对齐。
 */
@Component
public class BillingOutboxRepo implements BaseRepo {

    public static final byte STATUS_NEW = (byte) 0;
    public static final byte STATUS_SENT = (byte) 1;
    public static final byte STATUS_FAILED = (byte) 2;
    public static final byte STATUS_DEAD = (byte) 3;
    public static final byte STATUS_PROCESSING = (byte) 4;

    public static final String EVENT_TYPE_BILLING_SETTLED = "BILLING_SETTLED";
    public static final String EVENT_TYPE_QUOTA_THRESHOLD_ALERT = "QUOTA_THRESHOLD_ALERT";

    public static final int MAX_LAST_ERROR_LENGTH = 512;

    private static final int MAX_LEN_EVENT_ID = 64;
    private static final int MAX_LEN_AGGREGATE_ID = 64;
    private static final int MAX_LEN_EVENT_TYPE = 32;

    private final DSLContext db;

    @Autowired
    public BillingOutboxRepo(DSLContext db) {
        this.db = db;
    }

    /**
     * 幂等写入 Outbox 发件箱事件（基于 {@code uk_event_id} 去重）。
     *
     * @return {@code true} 表示首次入箱成功；{@code false} 表示事件已存在
     */
    public boolean insertIgnore(String eventId,
            String aggregateId,
            String eventType,
            String payloadJson,
            LocalDateTime nextRetryAt) {
        String validEventId = requireNonBlankMaxLen(eventId, "eventId", MAX_LEN_EVENT_ID);
        String validAggregateId = optionalMaxLen(aggregateId, "aggregateId", MAX_LEN_AGGREGATE_ID);
        String validEventType = requireNonBlankMaxLen(eventType, "eventType", MAX_LEN_EVENT_TYPE);
        if(StringUtils.isBlank(payloadJson)) {
            throw new IllegalArgumentException("payloadJson must not be blank");
        }
        LocalDateTime normalizedNextRetryAt = requireTruncatedToSeconds(nextRetryAt, "nextRetryAt");

        BillingOutboxEventRecord record = BILLING_OUTBOX_EVENT.newRecord();
        record.setEventId(validEventId);
        record.setAggregateId(validAggregateId);
        record.setEventType(validEventType);
        record.setPayload(JSON.valueOf(payloadJson));
        record.setStatus(STATUS_NEW);
        record.setRetryCount(0);
        record.setNextRetryAt(normalizedNextRetryAt);
        record.setLastError("");

        int affected = db.insertInto(BILLING_OUTBOX_EVENT)
                .set(record)
                .onDuplicateKeyIgnore()
                .execute();
        return affected == 1;
    }

    /**
     * 短事务内通过 {@code FOR UPDATE SKIP LOCKED} 批量抢占可执行事件并设置租约。
     * <p>
     * 实现契约：
     * <ol>
     *     <li>必须由调用方在短事务（如 {@code TransactionTemplate}）内调用，提交后立即释放行锁，再做事务外外部 I/O 投递；</li>
     *     <li>校验 {@code batchSize > 0}、{@code now != null}、{@code leaseSeconds > 0}（违者抛 {@link IllegalArgumentException}）；</li>
     *     <li>计算 {@code nowSec = now.truncatedTo(ChronoUnit.SECONDS)} 与 {@code leaseUntil = nowSec.plusSeconds(leaseSeconds)}，
     *         对齐 MySQL {@code TIMESTAMP(0)} 精度避免亚秒漂移导致 CAS {@code next_retry_at} 失配；</li>
     *     <li>查询 {@code status IN (0, 2, 4) AND next_retry_at <= nowSec}，按 {@code id ASC} 限流 {@code batchSize}，
     *         附加 {@code .forUpdate().skipLocked()} 并 fetch 为 {@link BillingOutboxEventDB}；</li>
     *     <li>若结果为空，直接返回 {@code Collections.emptyList()}；</li>
     *     <li>提取所有 {@code id}，批量 {@code UPDATE status = 4, next_retry_at = leaseUntil WHERE id IN (...)}；</li>
     *     <li>同步在内存中将返回列表中每个 POJO 的 {@code status} 与 {@code nextRetryAt} 置为 {@code STATUS_PROCESSING} / {@code leaseUntil}，
     *         供调用方在后续 {@link #markSent}/{@link #markFailed}/{@link #markDead} 中作为租约凭证使用。</li>
     * </ol>
     */
    public List<BillingOutboxEventDB> claimBatch(int batchSize, LocalDateTime now, int leaseSeconds) {
        if(batchSize <= 0) {
            throw new IllegalArgumentException("batchSize must be positive, got: " + batchSize);
        }
        if(leaseSeconds <= 0) {
            throw new IllegalArgumentException("leaseSeconds must be positive, got: " + leaseSeconds);
        }

        LocalDateTime nowSec = requireTruncatedToSeconds(now, "now");
        LocalDateTime leaseUntil = nowSec.plusSeconds(leaseSeconds);

        List<BillingOutboxEventDB> events = db.selectFrom(BILLING_OUTBOX_EVENT)
                .where(BILLING_OUTBOX_EVENT.STATUS.in(STATUS_NEW, STATUS_FAILED, STATUS_PROCESSING))
                .and(BILLING_OUTBOX_EVENT.NEXT_RETRY_AT.le(nowSec))
                .orderBy(BILLING_OUTBOX_EVENT.ID.asc())
                .limit(batchSize)
                .forUpdate()
                .skipLocked()
                .fetchInto(BillingOutboxEventDB.class);

        if(events.isEmpty()) {
            return Collections.emptyList();
        }

        List<Long> ids = events.stream().map(BillingOutboxEventDB::getId).collect(Collectors.toList());

        db.update(BILLING_OUTBOX_EVENT)
                .set(BILLING_OUTBOX_EVENT.STATUS, STATUS_PROCESSING)
                .set(BILLING_OUTBOX_EVENT.NEXT_RETRY_AT, leaseUntil)
                .where(BILLING_OUTBOX_EVENT.ID.in(ids))
                .execute();

        // 同步更新内存对象的状态和租约时间
        for(BillingOutboxEventDB event : events) {
            event.setStatus(STATUS_PROCESSING);
            event.setNextRetryAt(leaseUntil);
        }

        return events;
    }

    /**
     * CAS 标记事件投递成功（带租约时间戳防 ABA 迟到覆写）。
     */
    public boolean markSent(long id, LocalDateTime claimedLeaseAt) {
        LocalDateTime leaseSec = requireTruncatedToSeconds(claimedLeaseAt, "claimedLeaseAt");
        int affected = db.update(BILLING_OUTBOX_EVENT)
                .set(BILLING_OUTBOX_EVENT.STATUS, STATUS_SENT)
                .set(BILLING_OUTBOX_EVENT.LAST_ERROR, "")
                .where(BILLING_OUTBOX_EVENT.ID.eq(id))
                .and(BILLING_OUTBOX_EVENT.STATUS.eq(STATUS_PROCESSING))
                .and(BILLING_OUTBOX_EVENT.NEXT_RETRY_AT.eq(leaseSec))
                .execute();
        return affected == 1;
    }

    /**
     * CAS 标记事件投递失败并排期指数退避重试（带租约时间戳防 ABA 迟到覆写）。
     */
    public boolean markFailed(long id,
            LocalDateTime claimedLeaseAt,
            int nextRetryCount,
            LocalDateTime nextRetryAt,
            String lastError) {
        LocalDateTime leaseSec = requireTruncatedToSeconds(claimedLeaseAt, "claimedLeaseAt");
        LocalDateTime nextRetrySec = requireTruncatedToSeconds(nextRetryAt, "nextRetryAt");
        if(nextRetryCount < 0) {
            throw new IllegalArgumentException("nextRetryCount must be non-negative, got: " + nextRetryCount);
        }
        int affected = db.update(BILLING_OUTBOX_EVENT)
                .set(BILLING_OUTBOX_EVENT.STATUS, STATUS_FAILED)
                .set(BILLING_OUTBOX_EVENT.RETRY_COUNT, nextRetryCount)
                .set(BILLING_OUTBOX_EVENT.NEXT_RETRY_AT, nextRetrySec)
                .set(BILLING_OUTBOX_EVENT.LAST_ERROR, truncateError(lastError))
                .where(BILLING_OUTBOX_EVENT.ID.eq(id))
                .and(BILLING_OUTBOX_EVENT.STATUS.eq(STATUS_PROCESSING))
                .and(BILLING_OUTBOX_EVENT.NEXT_RETRY_AT.eq(leaseSec))
                .execute();
        return affected == 1;
    }

    /**
     * CAS 标记事件进入死信 {@code DEAD(3)}（带租约时间戳防 ABA 迟到覆写）。
     */
    public boolean markDead(long id,
            LocalDateTime claimedLeaseAt,
            int nextRetryCount,
            String lastError) {
        LocalDateTime leaseSec = requireTruncatedToSeconds(claimedLeaseAt, "claimedLeaseAt");
        if(nextRetryCount < 0) {
            throw new IllegalArgumentException("nextRetryCount must be non-negative, got: " + nextRetryCount);
        }
        int affected = db.update(BILLING_OUTBOX_EVENT)
                .set(BILLING_OUTBOX_EVENT.STATUS, STATUS_DEAD)
                .set(BILLING_OUTBOX_EVENT.RETRY_COUNT, nextRetryCount)
                .set(BILLING_OUTBOX_EVENT.LAST_ERROR, truncateError(lastError))
                .where(BILLING_OUTBOX_EVENT.ID.eq(id))
                .and(BILLING_OUTBOX_EVENT.STATUS.eq(STATUS_PROCESSING))
                .and(BILLING_OUTBOX_EVENT.NEXT_RETRY_AT.eq(leaseSec))
                .execute();
        return affected == 1;
    }

    public BillingOutboxEventDB findByEventId(String eventId) {
        if(StringUtils.isBlank(eventId)) {
            throw new IllegalArgumentException("eventId must not be blank");
        }
        return db.selectFrom(BILLING_OUTBOX_EVENT)
                .where(BILLING_OUTBOX_EVENT.EVENT_ID.eq(eventId.trim()))
                .fetchOneInto(BillingOutboxEventDB.class);
    }

    public List<BillingOutboxEventDB> findByAggregateId(String aggregateId) {
        if(StringUtils.isBlank(aggregateId)) {
            throw new IllegalArgumentException("aggregateId must not be blank");
        }
        return db.selectFrom(BILLING_OUTBOX_EVENT)
                .where(BILLING_OUTBOX_EVENT.AGGREGATE_ID.eq(aggregateId.trim()))
                .orderBy(BILLING_OUTBOX_EVENT.ID.asc())
                .fetchInto(BillingOutboxEventDB.class);
    }

    public static String truncateError(String error) {
        if(error == null) {
            return "";
        }
        if(error.length() <= MAX_LAST_ERROR_LENGTH) {
            return error;
        }
        return error.substring(0, MAX_LAST_ERROR_LENGTH);
    }

    private static LocalDateTime requireTruncatedToSeconds(LocalDateTime dateTime, String fieldName) {
        if(dateTime == null) {
            throw new IllegalArgumentException(fieldName + " must not be null");
        }
        return dateTime.truncatedTo(ChronoUnit.SECONDS);
    }

    private static String requireNonBlankMaxLen(String value, String fieldName, int maxLen) {
        if(StringUtils.isBlank(value)) {
            throw new IllegalArgumentException(fieldName + " must not be blank");
        }
        String trimmed = value.trim();
        if(trimmed.length() > maxLen) {
            throw new IllegalArgumentException(fieldName + " length exceeds " + maxLen + ": " + trimmed.length());
        }
        return trimmed;
    }

    private static String optionalMaxLen(String value, String fieldName, int maxLen) {
        if(StringUtils.isBlank(value)) {
            return "";
        }
        String trimmed = value.trim();
        if(trimmed.length() > maxLen) {
            throw new IllegalArgumentException(fieldName + " length exceeds " + maxLen + ": " + trimmed.length());
        }
        return trimmed;
    }
}
