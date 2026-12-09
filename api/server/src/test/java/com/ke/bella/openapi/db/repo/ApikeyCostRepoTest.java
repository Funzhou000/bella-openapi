package com.ke.bella.openapi.db.repo;

import com.ke.bella.openapi.tables.pojos.ApikeyMonthCostDB;
import com.ke.bella.openapi.tables.records.ApikeyMonthCostRecord;
import org.jooq.DSLContext;
import org.jooq.Record1;
import org.jooq.Result;
import org.jooq.SQLDialect;
import org.jooq.impl.DSL;
import org.jooq.tools.jdbc.MockConnection;
import org.jooq.tools.jdbc.MockResult;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;

import static com.ke.bella.openapi.Tables.APIKEY_MONTH_COST;
import static org.assertj.core.api.Assertions.assertThat;

public class ApikeyCostRepoTest {

    @Test
    public void incrementUsesAtomicOnDuplicateKeyUpdateAndReadCommittedIsolation() throws Exception {
        List<String> sqls = new ArrayList<>();
        List<Object[]> bindings = new ArrayList<>();
        MockConnection connection = new MockConnection(ctx -> {
            sqls.add(ctx.sql());
            bindings.add(ctx.bindings());
            return new MockResult[] { new MockResult(1) };
        });

        ApikeyCostRepo repo = new ApikeyCostRepo();
        ReflectionTestUtils.setField(repo, "db", DSL.using(connection, SQLDialect.MYSQL));

        BigDecimal delta = new BigDecimal("1.2500");
        repo.increment("ak-test-1", "2026-04", delta);

        assertThat(sqls).hasSize(1);
        String sql = normalizeSql(sqls.get(0));
        assertThat(sql)
                .startsWith("insert into `apikey_month_cost`")
                .contains("on duplicate key update")
                .contains("`amount` = (`apikey_month_cost`.`amount` + ?)");
        assertThat(Arrays.asList(bindings.get(0))).containsExactly("ak-test-1", "2026-04", delta, delta);

        Method incrementMethod = ApikeyCostRepo.class.getMethod("increment", String.class, String.class, BigDecimal.class);
        Transactional tx = incrementMethod.getAnnotation(Transactional.class);
        assertThat(tx).isNotNull();
        assertThat(tx.isolation()).isEqualTo(Isolation.READ_COMMITTED);

        Method insertMethod = ApikeyCostRepo.class.getMethod("insert", String.class, String.class);
        assertThat(insertMethod.isAnnotationPresent(Deprecated.class)).isTrue();
    }

    @Test
    public void queryCostReturnsStoredAmountOrNullWhenAbsent() {
        DSLContext resultDsl = DSL.using(SQLDialect.MYSQL);
        List<String> sqls = new ArrayList<>();
        List<Object[]> bindings = new ArrayList<>();
        MockConnection connection = new MockConnection(ctx -> {
            sqls.add(ctx.sql());
            bindings.add(ctx.bindings());
            Object[] params = ctx.bindings();
            if(params != null && params.length > 0 && "ak-existing".equals(params[0])) {
                Result<Record1<BigDecimal>> result = resultDsl.newResult(APIKEY_MONTH_COST.AMOUNT);
                Record1<BigDecimal> record = resultDsl.newRecord(APIKEY_MONTH_COST.AMOUNT);
                record.set(APIKEY_MONTH_COST.AMOUNT, new BigDecimal("42.5000"));
                result.add(record);
                return new MockResult[] { new MockResult(1, result) };
            }
            return new MockResult[] { new MockResult(0, resultDsl.newResult(APIKEY_MONTH_COST.AMOUNT)) };
        });

        ApikeyCostRepo repo = new ApikeyCostRepo();
        ReflectionTestUtils.setField(repo, "db", DSL.using(connection, SQLDialect.MYSQL));

        BigDecimal existing = repo.queryCost("ak-existing", "2026-04");
        BigDecimal missing = repo.queryCost("ak-missing", "2026-04");

        assertThat(existing).isEqualByComparingTo("42.5000");
        assertThat(missing).isNull();
        assertThat(sqls).hasSize(2);
        assertThat(normalizeSql(sqls.get(0))).contains("from `apikey_month_cost`", "`ak_code` = ?", "`month` = ?");
        assertThat(Arrays.asList(bindings.get(0))).containsExactly("ak-existing", "2026-04");
    }

    @Test
    public void queryByAkCodeReturnsMonthlyRows() {
        DSLContext resultDsl = DSL.using(SQLDialect.MYSQL);
        MockConnection connection = new MockConnection(ctx -> {
            Result<ApikeyMonthCostRecord> result = resultDsl.newResult(APIKEY_MONTH_COST);
            ApikeyMonthCostRecord record = resultDsl.newRecord(APIKEY_MONTH_COST);
            record.setId(1L);
            record.setAkCode("ak-history");
            record.setMonth("2026-04");
            record.setAmount(new BigDecimal("18.7500"));
            result.add(record);
            return new MockResult[] { new MockResult(1, result) };
        });

        ApikeyCostRepo repo = new ApikeyCostRepo();
        ReflectionTestUtils.setField(repo, "db", DSL.using(connection, SQLDialect.MYSQL));

        List<ApikeyMonthCostDB> rows = repo.queryByAkCode("ak-history");

        assertThat(rows).hasSize(1);
        assertThat(rows.get(0).getAkCode()).isEqualTo("ak-history");
        assertThat(rows.get(0).getMonth()).isEqualTo("2026-04");
        assertThat(rows.get(0).getAmount()).isEqualByComparingTo("18.7500");
    }

    private String normalizeSql(String sql) {
        return sql.toLowerCase(Locale.ROOT).replaceAll("\\s+", " ").trim();
    }
}
