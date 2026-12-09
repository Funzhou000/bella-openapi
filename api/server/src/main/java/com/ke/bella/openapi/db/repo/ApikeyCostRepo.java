package com.ke.bella.openapi.db.repo;

import static com.ke.bella.openapi.Tables.*;
import static org.springframework.transaction.annotation.Isolation.READ_COMMITTED;

import java.math.BigDecimal;
import java.util.List;

import javax.annotation.Resource;

import org.jooq.DSLContext;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import com.ke.bella.openapi.tables.pojos.ApikeyMonthCostDB;
import com.ke.bella.openapi.tables.records.ApikeyMonthCostRecord;

@Component
public class ApikeyCostRepo implements BaseRepo {
    @Resource
    private DSLContext db;

    /**
     * @deprecated Replaced by atomic upsert in {@link #increment(String, String, BigDecimal)}.
     * Calling {@code INSERT IGNORE} followed by {@code UPDATE} in the same transaction causes
     * InnoDB S-lock to X-lock upgrade deadlocks under concurrent first writes.
     */
    @Deprecated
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

    /**
     * Atomically inserts or increments the monthly cost for the given API key.
     * <p>
     * Relies on {@code READ_COMMITTED} isolation to prevent InnoDB gap-lock deadlocks on
     * concurrent {@code INSERT ... ON DUPLICATE KEY UPDATE}. Do NOT invoke this method inside
     * an outer {@code REPEATABLE_READ} transaction, as Spring's default {@code REQUIRED}
     * propagation joins the outer transaction rather than applying {@code READ_COMMITTED}.
     */
    @Transactional(isolation = READ_COMMITTED)
    public void increment(String akCode, String month, BigDecimal cost) {
        db.insertInto(APIKEY_MONTH_COST)
                .set(APIKEY_MONTH_COST.AK_CODE, akCode)
                .set(APIKEY_MONTH_COST.MONTH, month)
                .set(APIKEY_MONTH_COST.AMOUNT, cost)
                .onDuplicateKeyUpdate()
                .set(APIKEY_MONTH_COST.AMOUNT, APIKEY_MONTH_COST.AMOUNT.add(cost))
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
}
