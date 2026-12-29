package com.ke.bella.openapi.billing.quota;

import org.junit.Test;

import java.math.BigDecimal;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;

/**
 * QuotaAmountConverter 单元测试。
 */
public class QuotaAmountConverterTest {

    @Test
    public void testZeroAndExactConversion() {
        assertEquals(0L, QuotaAmountConverter.yuanToMicroCentsForQuota(BigDecimal.ZERO));
        assertEquals(0L, QuotaAmountConverter.centsToMicroCentsForFreeze(BigDecimal.ZERO));
        assertEquals(0L, QuotaAmountConverter.centsToMicroCentsForSettlement(BigDecimal.ZERO));
        assertEquals(new BigDecimal("0.0000"), QuotaAmountConverter.microCentsToCents(0L));

        assertEquals(1_000_000L, QuotaAmountConverter.yuanToMicroCentsForQuota(new BigDecimal("1")));
        assertEquals(10_000L, QuotaAmountConverter.centsToMicroCentsForFreeze(new BigDecimal("1")));
        assertEquals(10_000L, QuotaAmountConverter.centsToMicroCentsForSettlement(new BigDecimal("1")));
        assertEquals(new BigDecimal("1.0000"), QuotaAmountConverter.microCentsToCents(10_000L));
    }

    @Test
    public void testNegativeAndNullAmountsRejected() {
        assertThrowsIllegalArgument(() -> QuotaAmountConverter.yuanToMicroCentsForQuota(null));
        assertThrowsIllegalArgument(() -> QuotaAmountConverter.yuanToMicroCentsForQuota(new BigDecimal("-0.01")));
        assertThrowsIllegalArgument(() -> QuotaAmountConverter.centsToMicroCentsForFreeze(null));
        assertThrowsIllegalArgument(() -> QuotaAmountConverter.centsToMicroCentsForFreeze(new BigDecimal("-1")));
        assertThrowsIllegalArgument(() -> QuotaAmountConverter.centsToMicroCentsForSettlement(null));
        assertThrowsIllegalArgument(() -> QuotaAmountConverter.centsToMicroCentsForSettlement(new BigDecimal("-0.0001")));
        assertThrowsIllegalArgument(() -> QuotaAmountConverter.microCentsToCents(-1L));
    }

    @Test
    public void testRoundingPolicies_DownVsCeilingVsHalfUp() {
        // 1. 额度（元 -> 微厘）DOWN：1.9 微厘向下截断为 1
        assertEquals(1L, QuotaAmountConverter.yuanToMicroCentsForQuota(new BigDecimal("0.0000019")));

        // 2. 预冻结（分 -> 微厘）CEILING：1.1 微厘向上取整为 2；极小正数防抹成 0
        assertEquals(2L, QuotaAmountConverter.centsToMicroCentsForFreeze(new BigDecimal("0.00011")));
        assertEquals(1L, QuotaAmountConverter.centsToMicroCentsForFreeze(new BigDecimal("0.0000001")));

        // 3. 结算（分 -> 微厘）HALF_UP：1.4 微厘 -> 1；1.5 微厘 -> 2
        assertEquals(1L, QuotaAmountConverter.centsToMicroCentsForSettlement(new BigDecimal("0.00014")));
        assertEquals(2L, QuotaAmountConverter.centsToMicroCentsForSettlement(new BigDecimal("0.00015")));
    }

    @Test
    public void testMicroCentsToCents_LosslessScaleFour() {
        BigDecimal oneMicro = QuotaAmountConverter.microCentsToCents(1L);
        assertEquals(new BigDecimal("0.0001"), oneMicro);
        assertEquals(4, oneMicro.scale());

        BigDecimal trailingZero = QuotaAmountConverter.microCentsToCents(123_4500L);
        assertEquals(new BigDecimal("123.4500"), trailingZero);
        assertEquals(4, trailingZero.scale());

        long raw = 98_765_432_101L;
        BigDecimal cents = QuotaAmountConverter.microCentsToCents(raw);
        assertEquals(raw, QuotaAmountConverter.centsToMicroCentsForFreeze(cents));
        assertEquals(raw, QuotaAmountConverter.centsToMicroCentsForSettlement(cents));
    }

    @Test
    public void testLuaSafeIntegerUpperBound_OverflowRejected() {
        long max = QuotaAmountConverter.MAX_LUA_SAFE_MICRO_CENTS;
        BigDecimal maxCents = BigDecimal.valueOf(max, 4);
        BigDecimal maxYuan = BigDecimal.valueOf(max, 6);

        // 压线值允许通过
        assertEquals(max, QuotaAmountConverter.yuanToMicroCentsForQuota(maxYuan));
        assertEquals(max, QuotaAmountConverter.centsToMicroCentsForFreeze(maxCents));
        assertEquals(max, QuotaAmountConverter.centsToMicroCentsForSettlement(maxCents));
        assertEquals(maxCents, QuotaAmountConverter.microCentsToCents(max));

        // 超过 1 微厘必须在全部 4 个方法被拒绝
        BigDecimal overflowCents = BigDecimal.valueOf(max + 1L, 4);
        BigDecimal overflowYuan = BigDecimal.valueOf(max + 1L, 6);
        assertThrowsIllegalArgument(() -> QuotaAmountConverter.yuanToMicroCentsForQuota(overflowYuan));
        assertThrowsIllegalArgument(() -> QuotaAmountConverter.centsToMicroCentsForFreeze(overflowCents));
        assertThrowsIllegalArgument(() -> QuotaAmountConverter.centsToMicroCentsForSettlement(overflowCents));
        assertThrowsIllegalArgument(() -> QuotaAmountConverter.microCentsToCents(max + 1L));

        // CEILING 进位后突破上限也必须被拒绝
        BigDecimal ceilingOverflowCents = maxCents.add(new BigDecimal("0.00001"));
        assertThrowsIllegalArgument(() -> QuotaAmountConverter.centsToMicroCentsForFreeze(ceilingOverflowCents));
    }

    @Test
    public void testSignedMicroCentsToCents_RangeAndBounds() {
        long max = QuotaAmountConverter.MAX_LUA_SAFE_MICRO_CENTS;
        assertEquals(new BigDecimal("0.0000"), QuotaAmountConverter.signedMicroCentsToCents(0L));
        assertEquals(new BigDecimal("12.3456"), QuotaAmountConverter.signedMicroCentsToCents(123_456L));
        assertEquals(new BigDecimal("-12.3456"), QuotaAmountConverter.signedMicroCentsToCents(-123_456L));
        assertEquals(BigDecimal.valueOf(max, 4), QuotaAmountConverter.signedMicroCentsToCents(max));
        assertEquals(BigDecimal.valueOf(-max, 4), QuotaAmountConverter.signedMicroCentsToCents(-max));

        assertThrowsIllegalArgument(() -> QuotaAmountConverter.signedMicroCentsToCents(max + 1L));
        assertThrowsIllegalArgument(() -> QuotaAmountConverter.signedMicroCentsToCents(-max - 1L));
        assertThrowsIllegalArgument(() -> QuotaAmountConverter.signedMicroCentsToCents(Long.MIN_VALUE));
        assertThrowsIllegalArgument(() -> QuotaAmountConverter.signedMicroCentsToCents(Long.MAX_VALUE));
    }

    private static void assertThrowsIllegalArgument(Runnable action) {
        try {
            action.run();
            fail("Expected IllegalArgumentException");
        } catch (IllegalArgumentException expected) {
            // ok
        }
    }
}
