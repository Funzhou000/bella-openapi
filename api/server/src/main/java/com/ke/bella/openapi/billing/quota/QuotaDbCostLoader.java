package com.ke.bella.openapi.billing.quota;

import java.math.BigDecimal;

/**
 * 冷启动回源读取 MySQL 月度已用金额的函数式接口。
 * <p>
 * 生产环境由 {@link ApikeyQuotaDbCostLoader} 委托 {@code ApikeyCostRepo.queryCost} 实现；
 * 集成测试可注入带计数器的可控实现，精准验证并发冷启动回源次数。
 */
@FunctionalInterface
public interface QuotaDbCostLoader {

    /**
     * 查询指定 AK 在指定账期月份（{@code yyyy-MM}）的累计已用金额（单位：分）。
     * 返回 {@code null} 表示 DB 尚无该月记录，等价于 {@link BigDecimal#ZERO}。
     */
    BigDecimal loadMonthCostInCents(String akCode, String month);
}
