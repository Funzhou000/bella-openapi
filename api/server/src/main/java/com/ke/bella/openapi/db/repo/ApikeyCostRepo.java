package com.ke.bella.openapi.db.repo;

import static com.ke.bella.openapi.Tables.*;

import java.math.BigDecimal;
import java.util.List;
import java.util.regex.Pattern;

import javax.annotation.Resource;

import org.jooq.DSLContext;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import com.ke.bella.openapi.tables.pojos.ApikeyMonthCostDB;
import com.ke.bella.openapi.tables.records.ApikeyMonthCostRecord;
import org.apache.commons.lang3.StringUtils;

@Component
public class ApikeyCostRepo implements BaseRepo {
    private static final Pattern MONTH_PATTERN = Pattern.compile("^\\d{4}-(0[1-9]|1[0-2])$");

    @Resource
    private DSLContext db;

    public ApikeyCostRepo() {
    }

    @Autowired
    public ApikeyCostRepo(DSLContext db) {
        this.db = db;
    }

    @Transactional
    public void insert(String akCode, String month) {
        ApikeyMonthCostRecord rec = APIKEY_MONTH_COST.newRecord();
        rec.setAkCode(akCode);
        rec.setMonth(month);
        rec.setAmount(BigDecimal.ZERO);

        db.insertInto(APIKEY_MONTH_COST).set(rec)
                .onDuplicateKeyIgnore()
                .execute();
    }

    @Transactional
    public void increment(String akCode, String month, BigDecimal cost) {
        db.update(APIKEY_MONTH_COST)
                .set(APIKEY_MONTH_COST.AMOUNT, APIKEY_MONTH_COST.AMOUNT.add(cost))
                .where(APIKEY_MONTH_COST.AK_CODE.eq(akCode))
                .and(APIKEY_MONTH_COST.MONTH.eq(month))
                .execute();
    }

    /**
     * 原子建行并累加月度消费金额（单位：分）。
     * <p>
     * 语义：若 {@code (ak_code, month)} 不存在则原子插入 {@code deltaCents}，否则在原值上累加
     * {@code amount = amount + deltaCents}，单 SQL 消除月初首次建行竞态。
     * <p>
     * 实现契约：
     * <ul>
     *     <li>校验 {@code akCode}、{@code month} 非空白，{@code deltaCents} 非 null 且 {@code >= 0}（违者抛 {@link IllegalArgumentException}）；</li>
     *     <li>当 {@code deltaCents.compareTo(BigDecimal.ZERO) == 0} 时直接幂等返回 0，避免无意义加行锁；</li>
     *     <li>使用 jOOQ 单条 {@code insertInto(APIKEY_MONTH_COST, ...).values(...).onDuplicateKeyUpdate().set(AMOUNT, AMOUNT.add(deltaCents)).execute()}。</li>
     * </ul>
     *
     * @return MySQL 受影响行数（新插返回 1，冲突累加返回 2，0 元跳过返回 0）
     */
    @Transactional
    public int upsertIncrement(String akCode, String month, BigDecimal deltaCents) {
        if(StringUtils.isBlank(akCode)) {
            throw new IllegalArgumentException("akCode must not be blank");
        }
        if(StringUtils.isBlank(month)) {
            throw new IllegalArgumentException("month must not be blank");
        }
        if(deltaCents == null || deltaCents.compareTo(BigDecimal.ZERO) < 0) {
            throw new IllegalArgumentException("deltaCents must not be null or negative");
        }
        if(deltaCents.compareTo(BigDecimal.ZERO) == 0) {
            return 0;
        }

        return db.insertInto(APIKEY_MONTH_COST, APIKEY_MONTH_COST.AK_CODE, APIKEY_MONTH_COST.MONTH, APIKEY_MONTH_COST.AMOUNT)
                .values(akCode.trim(), month.trim(), deltaCents)
                .onDuplicateKeyUpdate()
                .set(APIKEY_MONTH_COST.AMOUNT, APIKEY_MONTH_COST.AMOUNT.add(deltaCents))
                .execute();
    }

    public BigDecimal queryCost(String akCode, String month) {
        return db.select(APIKEY_MONTH_COST.AMOUNT)
                .from(APIKEY_MONTH_COST)
                .where(APIKEY_MONTH_COST.AK_CODE.eq(akCode))
                .and(APIKEY_MONTH_COST.MONTH.eq(month))
                .fetchOneInto(BigDecimal.class);
    }

    public BigDecimal refreshCache(String akCode, String month) {
        return queryCost(akCode, month);
    }

    public List<ApikeyMonthCostDB> queryByAkCode(String akCode) {
        return db.selectFrom(APIKEY_MONTH_COST)
                .where(APIKEY_MONTH_COST.AK_CODE.eq(akCode))
                .fetchInto(ApikeyMonthCostDB.class);
    }

    /**
     * 按账期月份查询月度汇总账本（走 {@code idx_month} 索引，按 {@code ak_code} 升序），供对账扫描使用。
     */
    public List<ApikeyMonthCostDB> listByMonth(String month) {
        if(StringUtils.isBlank(month)) {
            throw new IllegalArgumentException("month must not be blank");
        }
        String validMonth = month.trim();
        if(!MONTH_PATTERN.matcher(validMonth).matches()) {
            throw new IllegalArgumentException("month must match yyyy-MM, got: " + month);
        }
        return db.selectFrom(APIKEY_MONTH_COST)
                .where(APIKEY_MONTH_COST.MONTH.eq(validMonth))
                .orderBy(APIKEY_MONTH_COST.AK_CODE.asc())
                .fetchInto(ApikeyMonthCostDB.class);
    }
}
