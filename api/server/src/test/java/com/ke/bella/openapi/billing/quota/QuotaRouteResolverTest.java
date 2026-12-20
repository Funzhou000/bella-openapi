package com.ke.bella.openapi.billing.quota;

import com.ke.bella.openapi.apikey.ApikeyInfo;
import org.junit.Test;

import java.util.Collections;
import java.util.HashSet;
import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * QuotaRouteResolver 单元测试：验证父子同桶同模式、hashCode 负数安全、全局 OFF 止血优先级与灰度边界。
 */
public class QuotaRouteResolverTest {

    @Test
    public void testSameParentChildrenAlwaysShareRootShardAndMode() {
        QuotaBillingProperties props = new QuotaBillingProperties();
        props.setMode(QuotaMode.ENFORCE);
        props.setShardCount(64);
        props.setGrayPercent(50);
        QuotaRouteResolver resolver = new QuotaRouteResolver(props);

        String parentAk = "ak-parent-enterprise-001";
        QuotaRouteDecision parentDecision = resolver.resolve(parentAk, null);
        assertEquals(parentAk, parentDecision.getRootAkCode());
        assertEquals("", parentDecision.getParentAkCode());
        assertFalse(parentDecision.hasParent());

        for (int i = 0; i < 100; i++) {
            QuotaRouteDecision childDecision = resolver.resolve("ak-child-" + i, parentAk);
            assertEquals(parentAk, childDecision.getRootAkCode());
            assertEquals(parentAk, childDecision.getParentAkCode());
            assertTrue(childDecision.hasParent());
            assertEquals(parentDecision.getShard(), childDecision.getShard());
            assertEquals(parentDecision.getHashTag(), childDecision.getHashTag());
            assertEquals(parentDecision.getMode(), childDecision.getMode());
            assertEquals("{q:" + parentDecision.getShard() + "}", childDecision.getHashTag());
        }
    }

    @Test
    public void testIndependentAkUsesOwnCodeAsRoot() {
        QuotaBillingProperties props = new QuotaBillingProperties();
        props.setMode(QuotaMode.SHADOW);
        props.setGrayPercent(100);
        QuotaRouteResolver resolver = new QuotaRouteResolver(props);

        QuotaRouteDecision nullParent = resolver.resolve("ak-solo-01", null);
        assertEquals("ak-solo-01", nullParent.getRootAkCode());
        assertEquals("", nullParent.getParentAkCode());
        assertFalse(nullParent.hasParent());
        assertTrue(nullParent.isShadow());

        QuotaRouteDecision blankParent = resolver.resolve("  ak-solo-01  ", "   ");
        assertEquals("ak-solo-01", blankParent.getAkCode());
        assertEquals("ak-solo-01", blankParent.getRootAkCode());
        assertEquals("", blankParent.getParentAkCode());
        assertFalse(blankParent.hasParent());
        assertEquals(nullParent.getShard(), blankParent.getShard());
    }

    @Test
    public void testHashCodeMinValueProducesNonNegativeShard() {
        String minHashStr = "polygenelubricants";
        assertEquals(Integer.MIN_VALUE, minHashStr.hashCode());

        int shard = QuotaRouteResolver.computeShard(minHashStr, 64);
        assertTrue("shard must be in [0, 64), got: " + shard, shard >= 0 && shard < 64);

        QuotaBillingProperties props = new QuotaBillingProperties();
        props.setMode(QuotaMode.ENFORCE);
        props.setGrayPercent(100);
        QuotaRouteResolver resolver = new QuotaRouteResolver(props);

        QuotaRouteDecision decision = resolver.resolve(minHashStr, null);
        assertEquals(0, decision.getShard());
        assertEquals("{q:0}", decision.getHashTag());
        assertTrue(decision.isEnforce());
    }

    @Test
    public void testGlobalOffOverridesWhitelistsAndPercent() {
        QuotaBillingProperties props = new QuotaBillingProperties();
        props.setMode(QuotaMode.OFF);
        props.setGrayPercent(100);
        props.setEnforceWhitelist(new HashSet<>(Collections.singletonList("ak-vip")));
        props.setShadowWhitelist(new HashSet<>(Collections.singletonList("ak-shadow")));
        QuotaRouteResolver resolver = new QuotaRouteResolver(props);

        assertTrue(resolver.resolve("ak-vip", null).isOff());
        assertTrue(resolver.resolve("ak-child", "ak-vip").isOff());
        assertTrue(resolver.resolve("ak-shadow", null).isOff());
        assertTrue(resolver.resolve("ak-normal", null).isOff());
    }

    @Test
    public void testWhitelistPriorityOverGrayPercent() {
        QuotaBillingProperties props = new QuotaBillingProperties();
        props.setMode(QuotaMode.SHADOW);
        props.setGrayPercent(0);
        Set<String> enforceSet = new HashSet<>();
        enforceSet.add("ak-enforce");
        enforceSet.add("ak-both");
        props.setEnforceWhitelist(enforceSet);
        Set<String> shadowSet = new HashSet<>();
        shadowSet.add("ak-shadow");
        shadowSet.add("ak-both");
        props.setShadowWhitelist(shadowSet);
        QuotaRouteResolver resolver = new QuotaRouteResolver(props);

        assertEquals(QuotaMode.ENFORCE, resolver.resolve("ak-enforce", null).getMode());
        assertEquals(QuotaMode.ENFORCE, resolver.resolve("ak-both", null).getMode());
        assertEquals(QuotaMode.ENFORCE, resolver.resolve("sub-1", "ak-both").getMode());
        assertEquals(QuotaMode.SHADOW, resolver.resolve("ak-shadow", null).getMode());
        assertEquals(QuotaMode.OFF, resolver.resolve("ak-other", null).getMode());
    }

    @Test
    public void testGrayPercentBoundaries() {
        QuotaBillingProperties props = new QuotaBillingProperties();
        props.setMode(QuotaMode.ENFORCE);
        QuotaRouteResolver resolver = new QuotaRouteResolver(props);

        props.setGrayPercent(0);
        for (int i = 0; i < 50; i++) {
            assertEquals(QuotaMode.OFF, resolver.resolve("ak-gray-" + i, null).getMode());
        }

        props.setGrayPercent(100);
        for (int i = 0; i < 50; i++) {
            assertEquals(QuotaMode.ENFORCE, resolver.resolve("ak-gray-" + i, null).getMode());
        }

        props.setGrayPercent(50);
        int enforcedCount = 0;
        for (int i = 0; i < 200; i++) {
            QuotaMode first = resolver.resolve("ak-gray-" + i, null).getMode();
            QuotaMode second = resolver.resolve("ak-gray-" + i, null).getMode();
            assertEquals(first, second);
            if(first == QuotaMode.ENFORCE) {
                enforcedCount++;
            }
        }
        assertTrue("expected partial rollout, enforcedCount=" + enforcedCount,
                enforcedCount > 0 && enforcedCount < 200);
    }

    @Test
    public void testResolveFromApikeyInfo() {
        QuotaBillingProperties props = new QuotaBillingProperties();
        props.setMode(QuotaMode.ENFORCE);
        props.setGrayPercent(100);
        QuotaRouteResolver resolver = new QuotaRouteResolver(props);

        ApikeyInfo info = ApikeyInfo.builder()
                .code("ak-sub-99")
                .parentCode("ak-root-01")
                .build();
        QuotaRouteDecision decision = resolver.resolve(info);
        assertEquals("ak-sub-99", decision.getAkCode());
        assertEquals("ak-root-01", decision.getParentAkCode());
        assertEquals("ak-root-01", decision.getRootAkCode());
        assertTrue(decision.isEnforce());
    }

    @Test(expected = IllegalArgumentException.class)
    public void testBlankAkCodeRejected() {
        new QuotaRouteResolver(new QuotaBillingProperties()).resolve("  ", null);
    }

    @Test(expected = IllegalArgumentException.class)
    public void testNullApikeyInfoRejected() {
        new QuotaRouteResolver(new QuotaBillingProperties()).resolve((ApikeyInfo) null);
    }

    @Test(expected = IllegalArgumentException.class)
    public void testNonPositiveShardCountRejected() {
        QuotaRouteResolver.computeShard("ak-1", 0);
    }

    @Test(expected = IllegalArgumentException.class)
    public void testNonPositiveConfiguredShardCountRejected() {
        QuotaBillingProperties props = new QuotaBillingProperties();
        props.setShardCount(-1);
        new QuotaRouteResolver(props).resolve("ak-1", null);
    }
}
