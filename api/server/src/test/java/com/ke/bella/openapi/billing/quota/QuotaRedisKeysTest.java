package com.ke.bella.openapi.billing.quota;

import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.fail;

/**
 * QuotaRedisKeys 单元测试。
 */
public class QuotaRedisKeysTest {

    @Test
    public void testAllKeyTemplates_NormalAndShadow() {
        assertEquals("quota:{q:7}:2026-12:bal:ak-child", QuotaRedisKeys.balanceKey("{q:7}", "2026-12", "ak-child", false));
        assertEquals("shadow:quota:{q:7}:2026-12:bal:ak-child", QuotaRedisKeys.balanceKey("{q:7}", "2026-12", "ak-child", true));

        assertEquals("quota:{q:7}:2026-12:req:req-1", QuotaRedisKeys.requestKey("{q:7}", "2026-12", "req-1", false));
        assertEquals("shadow:quota:{q:7}:2026-12:req:req-1", QuotaRedisKeys.requestKey("{q:7}", "2026-12", "req-1", true));

        assertEquals("quota:{q:7}:freeze:zset", QuotaRedisKeys.freezeZSetKey("{q:7}", false));
        assertEquals("shadow:quota:{q:7}:freeze:zset", QuotaRedisKeys.freezeZSetKey("{q:7}", true));

        assertEquals("quota:{q:7}:commit:stream", QuotaRedisKeys.commitStreamKey("{q:7}", false));
        assertEquals("shadow:quota:{q:7}:commit:stream", QuotaRedisKeys.commitStreamKey("{q:7}", true));

        assertEquals("quota:lock:init:ak-child:2026-12", QuotaRedisKeys.initLockKey("ak-child", "2026-12", false));
        assertEquals("shadow:quota:lock:init:ak-child:2026-12", QuotaRedisKeys.initLockKey("ak-child", "2026-12", true));

        assertEquals("quota:lock:reaper:{q:7}", QuotaRedisKeys.reaperLockKey("{q:7}", false));
        assertEquals("shadow:quota:lock:reaper:{q:7}", QuotaRedisKeys.reaperLockKey("{q:7}", true));
    }

    @Test
    public void testRouteDecisionConvenienceMethods_SameHashTagAndIndependentAk() {
        QuotaRouteDecision childRoute = QuotaRouteDecision.builder()
                .akCode("ak-child")
                .parentAkCode("ak-parent")
                .rootAkCode("ak-parent")
                .shard(12)
                .hashTag("{q:12}")
                .mode(QuotaMode.ENFORCE)
                .build();

        assertEquals("quota:{q:12}:2026-12:bal:ak-child", QuotaRedisKeys.childBalanceKey(childRoute, "2026-12"));
        assertEquals("quota:{q:12}:2026-12:bal:ak-parent", QuotaRedisKeys.parentBalanceKey(childRoute, "2026-12"));
        assertEquals("quota:{q:12}:2026-12:req:req-42", QuotaRedisKeys.requestKey(childRoute, "2026-12", "req-42"));
        assertEquals("quota:{q:12}:freeze:zset", QuotaRedisKeys.freezeZSetKey(childRoute));
        assertEquals("quota:{q:12}:commit:stream", QuotaRedisKeys.commitStreamKey(childRoute));
        assertEquals("req-42|ak-child|ak-parent|2026-12", QuotaRedisKeys.zsetMember(childRoute, "req-42", "2026-12"));

        QuotaRouteDecision soloShadowRoute = QuotaRouteDecision.builder()
                .akCode("ak-solo")
                .parentAkCode("")
                .rootAkCode("ak-solo")
                .shard(3)
                .hashTag("{q:3}")
                .mode(QuotaMode.SHADOW)
                .build();

        assertEquals("shadow:quota:{q:3}:2026-12:bal:ak-solo", QuotaRedisKeys.childBalanceKey(soloShadowRoute, "2026-12"));
        assertNull(QuotaRedisKeys.parentBalanceKey(soloShadowRoute, "2026-12"));
        assertEquals("shadow:quota:{q:3}:freeze:zset", QuotaRedisKeys.freezeZSetKey(soloShadowRoute));
        assertEquals("shadow:quota:{q:3}:commit:stream", QuotaRedisKeys.commitStreamKey(soloShadowRoute));
        assertEquals("req-99|ak-solo||2026-12", QuotaRedisKeys.zsetMember(soloShadowRoute, "req-99", "2026-12"));
    }

    @Test
    public void testZSetMember_WithAndWithoutParent() {
        assertEquals("req-1|child|parent|2026-12", QuotaRedisKeys.zsetMember("req-1", "child", "parent", "2026-12"));
        assertEquals("req-1|solo||2026-12", QuotaRedisKeys.zsetMember("req-1", "solo", "", "2026-12"));
        assertEquals("req-1|solo||2026-12", QuotaRedisKeys.zsetMember("req-1", "solo", null, "2026-12"));
    }

    @Test
    public void testParseZSetMember_ValidAndInvalid() {
        QuotaFreezeZSetMember child = QuotaRedisKeys.parseZSetMember("req-1|child|parent|2026-12");
        assertEquals("req-1", child.getRequestId());
        assertEquals("child", child.getAkCode());
        assertEquals("parent", child.getParentAkCode());
        assertEquals("parent", child.getRootAkCode());
        assertEquals("2026-12", child.getMonth());
        assertEquals("req-1|child|parent|2026-12", child.getRawMember());
        assertEquals(true, child.hasParent());

        QuotaFreezeZSetMember solo = QuotaRedisKeys.parseZSetMember("req-2|solo||2027-01");
        assertEquals("req-2", solo.getRequestId());
        assertEquals("solo", solo.getAkCode());
        assertEquals("", solo.getParentAkCode());
        assertEquals("solo", solo.getRootAkCode());
        assertEquals("2027-01", solo.getMonth());
        assertEquals("req-2|solo||2027-01", solo.getRawMember());
        assertEquals(false, solo.hasParent());

        assertThrowsIllegalArgument(() -> QuotaRedisKeys.parseZSetMember(null));
        assertThrowsIllegalArgument(() -> QuotaRedisKeys.parseZSetMember("   "));
        assertThrowsIllegalArgument(() -> QuotaRedisKeys.parseZSetMember("req-1|child|parent"));
        assertThrowsIllegalArgument(() -> QuotaRedisKeys.parseZSetMember("req-1|child|parent|2026-12|extra"));
        assertThrowsIllegalArgument(() -> QuotaRedisKeys.parseZSetMember("|child|parent|2026-12"));
        assertThrowsIllegalArgument(() -> QuotaRedisKeys.parseZSetMember("req-1||parent|2026-12"));
        assertThrowsIllegalArgument(() -> QuotaRedisKeys.parseZSetMember("req-1|child|parent|"));
        assertThrowsIllegalArgument(() -> QuotaRedisKeys.parseZSetMember("req-1|child|parent|2026-13"));
        assertThrowsIllegalArgument(() -> QuotaRedisKeys.parseZSetMember("req-1|same|same|2026-12"));
    }

    @Test
    public void testInvalidInputsRejected() {
        // invalid months
        assertThrowsIllegalArgument(() -> QuotaRedisKeys.balanceKey("{q:0}", "202612", "ak", false));
        assertThrowsIllegalArgument(() -> QuotaRedisKeys.balanceKey("{q:0}", "2026-13", "ak", false));
        assertThrowsIllegalArgument(() -> QuotaRedisKeys.balanceKey("{q:0}", "2026-00", "ak", false));
        assertThrowsIllegalArgument(() -> QuotaRedisKeys.balanceKey("{q:0}", " ", "ak", false));

        // invalid hashTags
        assertThrowsIllegalArgument(() -> QuotaRedisKeys.balanceKey("q:1", "2026-12", "ak", false));
        assertThrowsIllegalArgument(() -> QuotaRedisKeys.balanceKey("{q:-1}", "2026-12", "ak", false));
        assertThrowsIllegalArgument(() -> QuotaRedisKeys.freezeZSetKey("{quota:1}", false));
        assertThrowsIllegalArgument(() -> QuotaRedisKeys.reaperLockKey("", false));

        // pipe separator forbidden
        assertThrowsIllegalArgument(() -> QuotaRedisKeys.zsetMember("req|1", "child", "parent", "2026-12"));
        assertThrowsIllegalArgument(() -> QuotaRedisKeys.zsetMember("req-1", "ch|ild", "parent", "2026-12"));
        assertThrowsIllegalArgument(() -> QuotaRedisKeys.zsetMember("req-1", "child", "par|ent", "2026-12"));
        assertThrowsIllegalArgument(() -> QuotaRedisKeys.requestKey("{q:0}", "2026-12", "req|1", false));

        // self-parent forbidden
        assertThrowsIllegalArgument(() -> QuotaRedisKeys.zsetMember("req-1", "ak-same", "ak-same", "2026-12"));
        QuotaRouteDecision selfParentRoute = QuotaRouteDecision.builder()
                .akCode("ak-same")
                .parentAkCode("ak-same")
                .rootAkCode("ak-same")
                .shard(1)
                .hashTag("{q:1}")
                .mode(QuotaMode.ENFORCE)
                .build();
        assertThrowsIllegalArgument(() -> QuotaRedisKeys.parentBalanceKey(selfParentRoute, "2026-12"));
        assertThrowsIllegalArgument(() -> QuotaRedisKeys.childBalanceKey(selfParentRoute, "2026-12"));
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
