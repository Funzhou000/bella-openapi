package com.ke.bella.openapi.db.repo;

import static com.ke.bella.openapi.Tables.APIKEY_COST_LEDGER;

import java.math.BigDecimal;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Pattern;

import org.apache.commons.lang3.StringUtils;
import org.jooq.DSLContext;
import org.jooq.Field;
import org.jooq.Record2;
import org.jooq.Result;
import org.jooq.impl.DSL;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import com.ke.bella.openapi.tables.pojos.ApikeyCostLedgerDB;
import com.ke.bella.openapi.tables.records.ApikeyCostLedgerRecord;

/**
 * AK 请求级计费流水明细表（{@code apikey_cost_ledger}）数据访问层。
 * <p>
 * 作为幂等防双扣的第二道防线与对账唯一真相源，写入前在 Java 层做严格前置校验，
 * 确保 MySQL {@code INSERT IGNORE} 仅将 {@code uk_request_id} 唯一键冲突返回为 0，
 * 避免非法脏数据被静默降级为 Warning 误判为重复请求。
 */
@Component
public class ApikeyCostLedgerRepo implements BaseRepo {

    public static final byte STATUS_NORMAL = (byte) 1;
    public static final byte STATUS_LATE_COMMIT = (byte) 2;
    public static final byte STATUS_RECONCILE_COMPENSATED = (byte) 3;
    public static final byte STATUS_DIRECT_NO_FREEZE = (byte) 4;
    public static final byte STATUS_ORPHAN_COMMIT = (byte) 5;

    private static final int MAX_LEN_REQUEST_ID = 64;
    private static final int MAX_LEN_AK_CODE = 64;
    private static final int MAX_LEN_ENDPOINT = 64;
    private static final int MAX_LEN_MODEL = 64;
    private static final int MAX_LEN_CHANNEL_CODE = 64;
    private static final int MAX_LEN_BILLING_SOURCE = 32;
    private static final int MAX_AMOUNT_SCALE = 4;
    private static final Pattern MONTH_PATTERN = Pattern.compile("^\\d{4}-(0[1-9]|1[0-2])$");

    private final DSLContext db;

    @Autowired
    public ApikeyCostLedgerRepo(DSLContext db) {
        this.db = db;
    }

    /**
     * 幂等插入请求级流水记录。
     *
     * @return {@code true} 表示首次插入成功（affectedRows == 1）；{@code false} 表示 {@code uk_request_id} 重复被忽略
     */
    public boolean insertIgnore(String requestId,
            String akCode,
            String parentAkCode,
            String month,
            String endpoint,
            String model,
            String channelCode,
            BigDecimal frozenAmountCents,
            BigDecimal actualAmountCents,
            String billingSource,
            byte status) {
        String validRequestId = requireNonBlankMaxLen(requestId, "requestId", MAX_LEN_REQUEST_ID);
        String validAkCode = requireNonBlankMaxLen(akCode, "akCode", MAX_LEN_AK_CODE);
        String validParentAkCode = optionalMaxLen(parentAkCode, "parentAkCode", MAX_LEN_AK_CODE);
        if(validAkCode.equals(validParentAkCode)) {
            throw new IllegalArgumentException("parentAkCode must not equal akCode: " + validAkCode);
        }
        String validMonth = requireValidMonth(month);
        String validEndpoint = optionalMaxLen(endpoint, "endpoint", MAX_LEN_ENDPOINT);
        String validModel = optionalMaxLen(model, "model", MAX_LEN_MODEL);
        String validChannelCode = optionalMaxLen(channelCode, "channelCode", MAX_LEN_CHANNEL_CODE);
        BigDecimal validFrozen = requireValidAmountCents(frozenAmountCents, "frozenAmountCents");
        BigDecimal validActual = requireValidAmountCents(actualAmountCents, "actualAmountCents");
        String validBillingSource = requireNonBlankMaxLen(billingSource, "billingSource", MAX_LEN_BILLING_SOURCE);
        validateStatus(status);

        ApikeyCostLedgerRecord record = APIKEY_COST_LEDGER.newRecord();
        record.setRequestId(validRequestId);
        record.setAkCode(validAkCode);
        record.setParentAkCode(validParentAkCode);
        record.setMonth(validMonth);
        record.setEndpoint(validEndpoint);
        record.setModel(validModel);
        record.setChannelCode(validChannelCode);
        record.setFrozenAmount(validFrozen);
        record.setActualAmount(validActual);
        record.setBillingSource(validBillingSource);
        record.setStatus(status);

        int affected = db.insertInto(APIKEY_COST_LEDGER)
                .set(record)
                .onDuplicateKeyIgnore()
                .execute();
        return affected == 1;
    }

    public ApikeyCostLedgerDB findByRequestId(String requestId) {
        if(StringUtils.isBlank(requestId)) {
            throw new IllegalArgumentException("requestId must not be blank");
        }
        return db.selectFrom(APIKEY_COST_LEDGER)
                .where(APIKEY_COST_LEDGER.REQUEST_ID.eq(requestId.trim()))
                .fetchOneInto(ApikeyCostLedgerDB.class);
    }

    public long countByRequestId(String requestId) {
        if(StringUtils.isBlank(requestId)) {
            throw new IllegalArgumentException("requestId must not be blank");
        }
        Integer count = db.selectCount()
                .from(APIKEY_COST_LEDGER)
                .where(APIKEY_COST_LEDGER.REQUEST_ID.eq(requestId.trim()))
                .fetchOne(0, Integer.class);
        return count == null ? 0L : count.longValue();
    }

    /**
     * 汇总指定 AK（作为发起 AK 或父 AK）在某账期内的真实消费总额（单位：分）。
     */
    public BigDecimal sumActualAmountByAkAndMonth(String akCode, String month) {
        String validAkCode = requireNonBlankMaxLen(akCode, "akCode", MAX_LEN_AK_CODE);
        String validMonth = requireValidMonth(month);
        BigDecimal sum = db.select(DSL.coalesce(DSL.sum(APIKEY_COST_LEDGER.ACTUAL_AMOUNT), BigDecimal.ZERO))
                .from(APIKEY_COST_LEDGER)
                .where(APIKEY_COST_LEDGER.AK_CODE.eq(validAkCode)
                        .or(APIKEY_COST_LEDGER.PARENT_AK_CODE.eq(validAkCode)))
                .and(APIKEY_COST_LEDGER.MONTH.eq(validMonth))
                .fetchOne(0, BigDecimal.class);
        return sum == null ? BigDecimal.ZERO : sum;
    }

    /**
     * 按账期聚合全部 AK（独立 AK、子 AK 以及作为父 AK 的汇总消费）的流水总额（单位：分）。
     * <p>
     * 复用 {@code idx_ak_month} 与 {@code idx_parent_month}，通过两条 {@code GROUP BY} 在 {@link TreeMap} 中合并，
     * 与 {@link #sumActualAmountByAkAndMonth(String, String)} 语义严格等价且避免 N+1 查询。
     */
    public Map<String, BigDecimal> sumActualAmountByMonthGroupedByAk(String month) {
        String validMonth = requireValidMonth(month);
        Map<String, BigDecimal> totals = new TreeMap<>();
        Field<BigDecimal> sumField = DSL.coalesce(DSL.sum(APIKEY_COST_LEDGER.ACTUAL_AMOUNT), BigDecimal.ZERO);

        Result<Record2<String, BigDecimal>> directRows = db.select(APIKEY_COST_LEDGER.AK_CODE, sumField)
                .from(APIKEY_COST_LEDGER)
                .where(APIKEY_COST_LEDGER.MONTH.eq(validMonth))
                .groupBy(APIKEY_COST_LEDGER.AK_CODE)
                .fetch();
        for(Record2<String, BigDecimal> row : directRows) {
            String akCode = row.value1();
            BigDecimal amount = row.value2() == null ? BigDecimal.ZERO : row.value2();
            if(StringUtils.isNotBlank(akCode)) {
                totals.merge(akCode.trim(), amount, BigDecimal::add);
            }
        }

        Result<Record2<String, BigDecimal>> parentRows = db.select(APIKEY_COST_LEDGER.PARENT_AK_CODE, sumField)
                .from(APIKEY_COST_LEDGER)
                .where(APIKEY_COST_LEDGER.MONTH.eq(validMonth))
                .and(APIKEY_COST_LEDGER.PARENT_AK_CODE.ne(""))
                .groupBy(APIKEY_COST_LEDGER.PARENT_AK_CODE)
                .fetch();
        for(Record2<String, BigDecimal> row : parentRows) {
            String parentAkCode = row.value1();
            BigDecimal amount = row.value2() == null ? BigDecimal.ZERO : row.value2();
            if(StringUtils.isNotBlank(parentAkCode)) {
                totals.merge(parentAkCode.trim(), amount, BigDecimal::add);
            }
        }
        return totals;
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

    private static String requireValidMonth(String month) {
        if(StringUtils.isBlank(month)) {
            throw new IllegalArgumentException("month must not be blank");
        }
        String trimmed = month.trim();
        if(!MONTH_PATTERN.matcher(trimmed).matches()) {
            throw new IllegalArgumentException("month must match yyyy-MM, got: " + month);
        }
        return trimmed;
    }

    private static BigDecimal requireValidAmountCents(BigDecimal amount, String fieldName) {
        if(amount == null || amount.signum() < 0) {
            throw new IllegalArgumentException(fieldName + " must be non-null and non-negative, got: " + amount);
        }
        if(amount.scale() > MAX_AMOUNT_SCALE) {
            throw new IllegalArgumentException(fieldName + " scale exceeds " + MAX_AMOUNT_SCALE + ": " + amount);
        }
        return amount;
    }

    private static void validateStatus(byte status) {
        if(status < STATUS_NORMAL || status > STATUS_ORPHAN_COMMIT) {
            throw new IllegalArgumentException("status must be in [" + STATUS_NORMAL + ", " + STATUS_ORPHAN_COMMIT + "], got: " + status);
        }
    }
}
