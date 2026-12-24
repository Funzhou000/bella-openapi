package com.ke.bella.openapi.billing.quota;

import java.util.Objects;
import java.util.regex.Pattern;

import org.apache.commons.lang3.StringUtils;

/**
 * 月度汇总更新复合键（{@code akCode + month}）。
 * <p>
 * 实现 {@link Comparable}，严格按 {@code akCode} 字典序升序、再按 {@code month} 字典序升序排列，
 * 使微批落库的局部 {@link java.util.TreeMap} 强制所有消费线程以全局一致顺序加行锁，
 * 彻底消除跨月与父子 AK 交叉更新引发的 InnoDB 环路等待死锁。
 */
public final class AkMonthKey implements Comparable<AkMonthKey> {

    private static final Pattern MONTH_PATTERN = Pattern.compile("^\\d{4}-(0[1-9]|1[0-2])$");

    private final String akCode;
    private final String month;

    public AkMonthKey(String akCode, String month) {
        if(StringUtils.isBlank(akCode)) {
            throw new IllegalArgumentException("akCode must not be blank");
        }
        if(StringUtils.isBlank(month)) {
            throw new IllegalArgumentException("month must not be blank");
        }
        String validMonth = month.trim();
        if(!MONTH_PATTERN.matcher(validMonth).matches()) {
            throw new IllegalArgumentException("month must match yyyy-MM, got: " + month);
        }
        this.akCode = akCode.trim();
        this.month = validMonth;
    }

    public String getAkCode() {
        return akCode;
    }

    public String getMonth() {
        return month;
    }

    @Override
    public int compareTo(AkMonthKey other) {
        int akCmp = this.akCode.compareTo(other.akCode);
        if(akCmp != 0) {
            return akCmp;
        }
        return this.month.compareTo(other.month);
    }

    @Override
    public boolean equals(Object o) {
        if(this == o) {
            return true;
        }
        if(!(o instanceof AkMonthKey)) {
            return false;
        }
        AkMonthKey that = (AkMonthKey) o;
        return akCode.equals(that.akCode) && month.equals(that.month);
    }

    @Override
    public int hashCode() {
        return Objects.hash(akCode, month);
    }

    @Override
    public String toString() {
        return akCode + ":" + month;
    }
}
