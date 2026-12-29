package com.ke.bella.openapi.db.repo;

import static com.ke.bella.openapi.Tables.QUOTA_RECONCILE_DIFF;

import java.math.BigDecimal;
import java.util.List;

import org.apache.commons.lang3.StringUtils;
import org.jooq.DSLContext;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import com.ke.bella.openapi.tables.pojos.QuotaReconcileDiffDB;
import com.ke.bella.openapi.tables.records.QuotaReconcileDiffRecord;

/**
 * 配额对账与异常差异工单表（{@code quota_reconcile_diff}）数据访问层。
 * <p>
 * 依赖 {@code uk_diff_key} 幂等登记各类异常工单，并自动截断 {@code detail} 至 512 字符防止严格模式报错。
 */
@Component
public class QuotaReconcileDiffRepo implements BaseRepo {

    public static final byte STATUS_OPEN = (byte) 0;
    public static final byte STATUS_AUTO_FIXED = (byte) 1;
    public static final byte STATUS_RESOLVED = (byte) 2;

    public static final String DIFF_TYPE_ZOMBIE_TIMEOUT = "ZOMBIE_TIMEOUT";
    public static final String DIFF_TYPE_LATE_COMMIT = "LATE_COMMIT";
    public static final String DIFF_TYPE_ORPHAN_COMMIT = "ORPHAN_COMMIT";
    public static final String DIFF_TYPE_POISON_STREAM_MSG = "POISON_STREAM_MSG";
    public static final String DIFF_TYPE_LEDGER_SUMMARY_DIFF = "LEDGER_SUMMARY_DIFF";
    public static final String DIFF_TYPE_REDIS_MYSQL_DIFF = "REDIS_MYSQL_DIFF";
    public static final String DIFF_TYPE_MISSING_BILLING = "MISSING_BILLING";
    public static final String DIFF_TYPE_AMOUNT_MISMATCH = "AMOUNT_MISMATCH";

    public static final int MAX_DETAIL_LENGTH = 512;

    private static final int MAX_LEN_DIFF_KEY = 128;
    private static final int MAX_LEN_DIFF_TYPE = 32;
    private static final int MAX_LEN_AK_CODE = 64;
    private static final int MAX_LEN_MONTH = 16;
    private static final int MAX_LEN_REQUEST_ID = 64;

    private final DSLContext db;

    @Autowired
    public QuotaReconcileDiffRepo(DSLContext db) {
        this.db = db;
    }

    /**
     * 按 {@code uk_diff_key} 幂等登记对账/异常工单。
     *
     * @return {@code true} 表示首次登记成功；{@code false} 表示该 {@code diffKey} 已存在
     */
    public boolean insertIgnore(String diffKey,
            String diffType,
            String akCode,
            String month,
            String requestId,
            BigDecimal expectedAmount,
            BigDecimal actualAmount,
            BigDecimal diffAmount,
            byte status,
            String detail) {
        String validDiffKey = requireNonBlankMaxLen(diffKey, "diffKey", MAX_LEN_DIFF_KEY);
        String validDiffType = requireNonBlankMaxLen(diffType, "diffType", MAX_LEN_DIFF_TYPE);

        QuotaReconcileDiffRecord record = QUOTA_RECONCILE_DIFF.newRecord();
        record.setDiffKey(validDiffKey);
        record.setDiffType(validDiffType);
        record.setAkCode(truncateOptional(akCode, MAX_LEN_AK_CODE));
        record.setMonth(truncateOptional(month, MAX_LEN_MONTH));
        record.setRequestId(truncateOptional(requestId, MAX_LEN_REQUEST_ID));
        record.setExpectedAmount(expectedAmount == null ? BigDecimal.ZERO : expectedAmount);
        record.setActualAmount(actualAmount == null ? BigDecimal.ZERO : actualAmount);
        record.setDiffAmount(diffAmount == null ? BigDecimal.ZERO : diffAmount);
        record.setStatus(status);
        record.setDetail(truncateDetail(detail));

        int affected = db.insertInto(QUOTA_RECONCILE_DIFF)
                .set(record)
                .onDuplicateKeyIgnore()
                .execute();
        return affected == 1;
    }

    public QuotaReconcileDiffDB findByDiffKey(String diffKey) {
        if(StringUtils.isBlank(diffKey)) {
            throw new IllegalArgumentException("diffKey must not be blank");
        }
        return db.selectFrom(QUOTA_RECONCILE_DIFF)
                .where(QUOTA_RECONCILE_DIFF.DIFF_KEY.eq(diffKey.trim()))
                .fetchOneInto(QuotaReconcileDiffDB.class);
    }

    public List<QuotaReconcileDiffDB> listByMonthAndType(String month, String diffType) {
        String validMonth = requireNonBlankMaxLen(month, "month", MAX_LEN_MONTH);
        String validDiffType = requireNonBlankMaxLen(diffType, "diffType", MAX_LEN_DIFF_TYPE);
        return db.selectFrom(QUOTA_RECONCILE_DIFF)
                .where(QUOTA_RECONCILE_DIFF.MONTH.eq(validMonth))
                .and(QUOTA_RECONCILE_DIFF.DIFF_TYPE.eq(validDiffType))
                .orderBy(QUOTA_RECONCILE_DIFF.ID.asc())
                .fetchInto(QuotaReconcileDiffDB.class);
    }

    public static String truncateDetail(String detail) {
        return truncateOptional(detail, MAX_DETAIL_LENGTH);
    }

    private static String truncateOptional(String value, int maxLen) {
        if(value == null) {
            return "";
        }
        if(value.length() <= maxLen) {
            return value;
        }
        return value.substring(0, maxLen);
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
}
