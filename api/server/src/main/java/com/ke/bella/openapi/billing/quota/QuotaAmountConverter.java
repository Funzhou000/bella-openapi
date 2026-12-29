package com.ke.bella.openapi.billing.quota;

import java.math.BigDecimal;
import java.math.RoundingMode;

/**
 * 全链路唯一金额单位转换口（收口所有 元 / 分 / 微厘 换算）。
 * <p>
 * 基准：1 元 = 100 分 = 1,000,000 微厘（1 分 = 10,000 微厘）。
 * <ul>
 *     <li>Redis 全链路：long 微厘（受 Lua 5.1 IEEE 754 double 精确整数上限 2^53 - 1 约束，约 90.07 亿元）</li>
 *     <li>MySQL 全链路：DECIMAL(16, 4) 分（4 位小数与微厘 1:1 精确无损映射）</li>
 * </ul>
 */
public final class QuotaAmountConverter {

    public static final long MICRO_CENTS_PER_CENT = 10_000L;
    public static final long MICRO_CENTS_PER_YUAN = 1_000_000L;

    /**
     * Redis 内嵌 Lua 5.1 使用 IEEE 754 double 表示数值，最大连续精确整数为 2^53 - 1。
     */
    public static final long MAX_LUA_SAFE_MICRO_CENTS = (1L << 53) - 1L;

    private static final BigDecimal BD_MICRO_CENTS_PER_CENT = BigDecimal.valueOf(MICRO_CENTS_PER_CENT);
    private static final BigDecimal BD_MICRO_CENTS_PER_YUAN = BigDecimal.valueOf(MICRO_CENTS_PER_YUAN);
    private static final BigDecimal BD_MAX_LUA_SAFE_MICRO_CENTS = BigDecimal.valueOf(MAX_LUA_SAFE_MICRO_CENTS);

    private QuotaAmountConverter() {
    }

    /**
     * 月额度（元）-> Redis 微厘。
     * <p>
     * 契约：
     * - yuan 不能为 null，不能为负数（违者抛 IllegalArgumentException）；
     * - 使用 {@link RoundingMode#DOWN} 向下截断（宁可少批不可多批）；
     * - 校验转换后微厘值不超过 {@link #MAX_LUA_SAFE_MICRO_CENTS}。
     */
    public static long yuanToMicroCentsForQuota(BigDecimal yuan) {
        return toMicroCents(yuan, BD_MICRO_CENTS_PER_YUAN, RoundingMode.DOWN, "yuan");
    }

    /**
     * 预冻结金额（分）-> Redis 微厘。
     * <p>
     * 契约：
     * - cents 不能为 null，不能为负数（违者抛 IllegalArgumentException）；
     * - 使用 {@link RoundingMode#CEILING} 向上取整（宁可多冻 1 微厘，避免小额请求被抹成 0 或少冻）；
     * - 校验转换后微厘值不超过 {@link #MAX_LUA_SAFE_MICRO_CENTS}。
     */
    public static long centsToMicroCentsForFreeze(BigDecimal cents) {
        return toMicroCents(cents, BD_MICRO_CENTS_PER_CENT, RoundingMode.CEILING, "cents");
    }

    /**
     * 实际结算金额（分）-> Redis 微厘。
     * <p>
     * 契约：
     * - cents 不能为 null，不能为负数（违者抛 IllegalArgumentException）；
     * - 使用 {@link RoundingMode#HALF_UP} 四舍五入（真实账单公平无偏）；
     * - 校验转换后微厘值不超过 {@link #MAX_LUA_SAFE_MICRO_CENTS}。
     */
    public static long centsToMicroCentsForSettlement(BigDecimal cents) {
        return toMicroCents(cents, BD_MICRO_CENTS_PER_CENT, RoundingMode.HALF_UP, "cents");
    }

    /**
     * Redis 微厘 -> MySQL DECIMAL(16, 4)（单位：分）。
     * <p>
     * 契约：
     * - microCents 必须满足 0 <= microCents <= {@link #MAX_LUA_SAFE_MICRO_CENTS}（违者抛 IllegalArgumentException）；
     * - 使用 {@link BigDecimal#valueOf(long, int)}（scale=4）实现 1:1 精确无损还原。
     */
    public static BigDecimal microCentsToCents(long microCents) {
        if(microCents < 0 || microCents > MAX_LUA_SAFE_MICRO_CENTS) {
            throw new IllegalArgumentException(
                    "microCents must be in [0, " + MAX_LUA_SAFE_MICRO_CENTS + "], got: " + microCents);
        }
        return BigDecimal.valueOf(microCents, 4);
    }

    /**
     * 有符号 Redis 微厘差额 -> MySQL DECIMAL(16, 4)（单位：分），用于对账差额与负向纠偏。
     * <p>
     * 使用区间比较而非 {@code Math.abs(microCents)}，避免 {@link Long#MIN_VALUE} 溢出。
     */
    public static BigDecimal signedMicroCentsToCents(long microCents) {
        if(microCents < -MAX_LUA_SAFE_MICRO_CENTS || microCents > MAX_LUA_SAFE_MICRO_CENTS) {
            throw new IllegalArgumentException(
                    "signed microCents must be in [" + (-MAX_LUA_SAFE_MICRO_CENTS) + ", " + MAX_LUA_SAFE_MICRO_CENTS + "], got: " + microCents);
        }
        return BigDecimal.valueOf(microCents, 4);
    }

    private static long toMicroCents(BigDecimal amount, BigDecimal multiplier, RoundingMode roundingMode, String fieldName) {
        if(amount == null || amount.signum() < 0) {
            throw new IllegalArgumentException(fieldName + " must be non-null and non-negative, got: " + amount);
        }
        BigDecimal scaled = amount.multiply(multiplier).setScale(0, roundingMode);
        return toSafeMicroCents(scaled, fieldName);
    }

    /**
     * 把已舍入到 scale=0 的微厘 BigDecimal 安全转为 long，防止静默溢出与突破 Lua 5.1 精确整数上限。
     */
    private static long toSafeMicroCents(BigDecimal scaled, String fieldName) {
        if(scaled == null || scaled.signum() < 0) {
            throw new IllegalArgumentException(fieldName + " microCents must be non-null and non-negative, got: " + scaled);
        }
        if(scaled.compareTo(BD_MAX_LUA_SAFE_MICRO_CENTS) > 0) {
            throw new IllegalArgumentException(
                    fieldName + " exceeds Lua safe integer max (" + MAX_LUA_SAFE_MICRO_CENTS + " microCents), got: " + scaled);
        }
        return scaled.longValueExact();
    }
}
