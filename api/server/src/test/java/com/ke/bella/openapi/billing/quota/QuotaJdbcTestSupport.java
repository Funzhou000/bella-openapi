package com.ke.bella.openapi.billing.quota;

import static com.ke.bella.openapi.Tables.APIKEY_COST_LEDGER;
import static com.ke.bella.openapi.Tables.APIKEY_MONTH_COST;
import static com.ke.bella.openapi.Tables.BILLING_OUTBOX_EVENT;
import static com.ke.bella.openapi.Tables.QUOTA_RECONCILE_DIFF;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.commons.lang3.StringUtils;
import org.jooq.DSLContext;
import org.jooq.SQLDialect;
import org.jooq.impl.DSL;
import org.redisson.Redisson;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.StringCodec;
import org.redisson.config.Config;
import org.redisson.config.SingleServerConfig;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.TransactionAwareDataSourceProxy;
import org.springframework.transaction.support.TransactionTemplate;

import com.ke.bella.openapi.db.repo.ApikeyCostLedgerRepo;
import com.ke.bella.openapi.db.repo.ApikeyCostRepo;
import com.ke.bella.openapi.db.repo.BillingOutboxRepo;
import com.ke.bella.openapi.db.repo.QuotaReconcileDiffRepo;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

/**
 * PR-3 轻量级 MySQL 8.0 + Redis 6.2 集成测试夹具（非测试类，不以 {@code Test} / {@code IT} 结尾）。
 * <p>
 * 关键设计：必须使用 {@link TransactionAwareDataSourceProxy} 包装 {@link HikariDataSource} 再交给 jOOQ
 * {@link DSL#using(javax.sql.DataSource, SQLDialect)}，保证 jOOQ SQL 与 Spring {@link TransactionTemplate}
 * 复用 ThreadLocal 绑定的同一条 JDBC 连接（避免事务不回滚、{@code SKIP LOCKED} 提前释锁及连接池自死锁）。
 */
public class QuotaJdbcTestSupport {

    private final HikariDataSource rawDataSource;
    private final TransactionTemplate transactionTemplate;
    private final DSLContext dsl;
    private final RedissonClient redissonClient;

    private final ApikeyCostRepo apikeyCostRepo;
    private final ApikeyCostLedgerRepo ledgerRepo;
    private final BillingOutboxRepo outboxRepo;
    private final QuotaReconcileDiffRepo reconcileDiffRepo;

    public QuotaJdbcTestSupport(boolean initRedis) {
        String mysqlHost = resolveSetting("bella.mysql.host", "BELLA_MYSQL_HOST", "127.0.0.1");
        int mysqlPort = Integer.parseInt(resolveSetting("bella.mysql.port", "BELLA_MYSQL_PORT", "13306"));
        String mysqlDb = resolveSetting("bella.mysql.db", "BELLA_MYSQL_DB", "bella_openapi");
        String mysqlUser = resolveSetting("bella.mysql.user", "BELLA_MYSQL_USER", "bella_user");
        String mysqlPassword = resolvePassword("bella.mysql.password", "BELLA_MYSQL_PASSWORD", "123456");

        String jdbcUrl = "jdbc:mysql://" + mysqlHost + ":" + mysqlPort + "/" + mysqlDb
                + "?useUnicode=true&characterEncoding=UTF-8&serverTimezone=Asia/Shanghai"
                + "&allowPublicKeyRetrieval=true&useSSL=false";

        HikariConfig hikariConfig = new HikariConfig();
        hikariConfig.setJdbcUrl(jdbcUrl);
        hikariConfig.setUsername(mysqlUser);
        hikariConfig.setPassword(mysqlPassword);
        hikariConfig.setDriverClassName("com.mysql.cj.jdbc.Driver");
        hikariConfig.setMaximumPoolSize(32);
        hikariConfig.setMinimumIdle(4);
        hikariConfig.setConnectionTimeout(10_000L);
        this.rawDataSource = new HikariDataSource(hikariConfig);

        DataSourceTransactionManager txManager = new DataSourceTransactionManager(this.rawDataSource);
        this.transactionTemplate = new TransactionTemplate(txManager);

        TransactionAwareDataSourceProxy txAwareDs = new TransactionAwareDataSourceProxy(this.rawDataSource);
        this.dsl = DSL.using(txAwareDs, SQLDialect.MYSQL);

        this.apikeyCostRepo = new ApikeyCostRepo(this.dsl);
        this.ledgerRepo = new ApikeyCostLedgerRepo(this.dsl);
        this.outboxRepo = new BillingOutboxRepo(this.dsl);
        this.reconcileDiffRepo = new QuotaReconcileDiffRepo(this.dsl);

        if(initRedis) {
            String redisHost = resolveSetting("bella.redis.host", "BELLA_REDIS_HOST", "127.0.0.1");
            int redisPort = Integer.parseInt(resolveSetting("bella.redis.port", "BELLA_REDIS_PORT", "16379"));
            // 必须按 != null 判定，避免 CI 显式传 BELLA_REDIS_PASSWORD="" 时误回落到默认密码 123456
            String redisPassword = resolvePassword("bella.redis.password", "BELLA_REDIS_PASSWORD", "123456");

            Config config = new Config();
            config.setCodec(StringCodec.INSTANCE);
            SingleServerConfig singleServer = config.useSingleServer()
                    .setAddress("redis://" + redisHost + ":" + redisPort)
                    .setConnectionPoolSize(64)
                    .setConnectionMinimumIdleSize(8)
                    .setTimeout(5_000);
            if(StringUtils.isNotBlank(redisPassword)) {
                singleServer.setPassword(redisPassword);
            }
            this.redissonClient = Redisson.create(config);
        } else {
            this.redissonClient = null;
        }
    }

    public DSLContext dsl() {
        return dsl;
    }

    public TransactionTemplate transactionTemplate() {
        return transactionTemplate;
    }

    public RedissonClient redissonClient() {
        return redissonClient;
    }

    public ApikeyCostRepo apikeyCostRepo() {
        return apikeyCostRepo;
    }

    public ApikeyCostLedgerRepo ledgerRepo() {
        return ledgerRepo;
    }

    public BillingOutboxRepo outboxRepo() {
        return outboxRepo;
    }

    public QuotaReconcileDiffRepo reconcileDiffRepo() {
        return reconcileDiffRepo;
    }

    public void cleanupMySqlByRunId(String runId) {
        String pattern = "%" + runId + "%";
        dsl.deleteFrom(APIKEY_COST_LEDGER)
                .where(APIKEY_COST_LEDGER.REQUEST_ID.like(pattern)
                        .or(APIKEY_COST_LEDGER.AK_CODE.like(pattern))
                        .or(APIKEY_COST_LEDGER.PARENT_AK_CODE.like(pattern)))
                .execute();
        dsl.deleteFrom(APIKEY_MONTH_COST)
                .where(APIKEY_MONTH_COST.AK_CODE.like(pattern))
                .execute();
        dsl.deleteFrom(BILLING_OUTBOX_EVENT)
                .where(BILLING_OUTBOX_EVENT.EVENT_ID.like(pattern)
                        .or(BILLING_OUTBOX_EVENT.AGGREGATE_ID.like(pattern)))
                .execute();
        dsl.deleteFrom(QUOTA_RECONCILE_DIFF)
                .where(QUOTA_RECONCILE_DIFF.DIFF_KEY.like(pattern)
                        .or(QUOTA_RECONCILE_DIFF.REQUEST_ID.like(pattern)))
                .execute();
    }

    public void cleanupRedisByShard(int shard) {
        if(redissonClient == null) {
            return;
        }
        redissonClient.getKeys().deleteByPattern("*quota:{q:" + shard + "}:*");
    }

    public void close() {
        if(redissonClient != null) {
            redissonClient.shutdown();
        }
        if(rawDataSource != null && !rawDataSource.isClosed()) {
            rawDataSource.close();
        }
    }

    private static String resolveSetting(String sysProp, String envKey, String defaultValue) {
        String propVal = System.getProperty(sysProp);
        if(StringUtils.isNotBlank(propVal)) {
            return propVal.trim();
        }
        String envVal = System.getenv(envKey);
        if(StringUtils.isNotBlank(envVal)) {
            return envVal.trim();
        }
        return defaultValue;
    }

    private static String resolvePassword(String sysProp, String envKey, String defaultValue) {
        String propVal = System.getProperty(sysProp);
        if(propVal != null) {
            return propVal.trim();
        }
        String envVal = System.getenv(envKey);
        if(envVal != null) {
            return envVal.trim();
        }
        return defaultValue;
    }

    /**
     * 可控时钟，供 Outbox 租约到期与指数退避测试确定性推进时间（无需 {@code Thread.sleep}）。
     */
    public static final class MutableClock extends Clock {
        private final AtomicReference<Instant> current;
        private final ZoneId zone;

        public MutableClock(Instant initial, ZoneId zone) {
            this.current = new AtomicReference<>(initial);
            this.zone = zone;
        }

        public void advanceSeconds(long seconds) {
            current.updateAndGet(inst -> inst.plusSeconds(seconds));
        }

        public void setInstant(Instant instant) {
            current.set(instant);
        }

        @Override
        public ZoneId getZone() {
            return zone;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return new MutableClock(current.get(), zone);
        }

        @Override
        public Instant instant() {
            return current.get();
        }
    }
}
