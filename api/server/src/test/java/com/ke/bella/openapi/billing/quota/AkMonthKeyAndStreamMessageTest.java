package com.ke.bella.openapi.billing.quota;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.math.BigDecimal;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.TreeMap;

import org.junit.Test;
import org.redisson.api.PendingResult;
import org.redisson.api.StreamGroup;
import org.redisson.api.StreamMessageId;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.ke.bella.openapi.db.repo.ApikeyCostLedgerRepo;
import com.ke.bella.openapi.db.repo.BillingOutboxRepo;
import com.ke.bella.openapi.db.repo.QuotaReconcileDiffRepo;

/**
 * PR-3 Stage 2 纯逻辑单元测试（零 Docker / DB / Redis 依赖）。
 */
public class AkMonthKeyAndStreamMessageTest {

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    @Test
    public void testAkMonthKeyOrderingAndValidation() {
        TreeMap<AkMonthKey, BigDecimal> map = new TreeMap<>();
        AkMonthKey k1 = new AkMonthKey("ak-b", "2026-12");
        AkMonthKey k2 = new AkMonthKey("ak-a", "2027-01");
        AkMonthKey k3 = new AkMonthKey("ak-a", "2026-12");
        map.put(k1, new BigDecimal("1.0000"));
        map.put(k2, new BigDecimal("2.0000"));
        map.put(k3, new BigDecimal("3.0000"));

        Iterator<AkMonthKey> it = map.keySet().iterator();
        assertEquals(new AkMonthKey("ak-a", "2026-12"), it.next());
        assertEquals(new AkMonthKey("ak-a", "2027-01"), it.next());
        assertEquals(new AkMonthKey("ak-b", "2026-12"), it.next());

        assertEquals(k3, new AkMonthKey("ak-a", "2026-12"));
        assertEquals(k3.hashCode(), new AkMonthKey("ak-a", "2026-12").hashCode());

        assertThrowsIllegalArg(() -> new AkMonthKey(" ", "2026-12"));
        assertThrowsIllegalArg(() -> new AkMonthKey("ak-a", "202612"));
        assertThrowsIllegalArg(() -> new AkMonthKey("ak-a", "2026-13"));
    }

    @Test
    public void testStreamMessageParseAllCommitTypesAndJsonPayload() throws Exception {
        String[][] cases = new String[][] {
                { QuotaCommitStreamMessage.COMMIT_TYPE_NORMAL, String.valueOf(ApikeyCostLedgerRepo.STATUS_NORMAL) },
                { QuotaCommitStreamMessage.COMMIT_TYPE_LATE_COMMIT, String.valueOf(ApikeyCostLedgerRepo.STATUS_LATE_COMMIT) },
                { QuotaCommitStreamMessage.COMMIT_TYPE_DIRECT_NO_FREEZE, String.valueOf(ApikeyCostLedgerRepo.STATUS_DIRECT_NO_FREEZE) },
                { QuotaCommitStreamMessage.COMMIT_TYPE_ORPHAN_COMMIT, String.valueOf(ApikeyCostLedgerRepo.STATUS_ORPHAN_COMMIT) }
        };

        for(String[] c : cases) {
            Map<String, String> fields = validFields();
            fields.put(QuotaCommitStreamMessage.FIELD_COMMIT_TYPE, c[0]);
            QuotaCommitStreamMessage msg = QuotaCommitStreamMessage.parse(new StreamMessageId(1000L, 1L), fields);

            assertEquals(Byte.parseByte(c[1]), msg.resolveLedgerStatus());
            assertTrue(msg.hasParentAk());
            assertEquals(0, new BigDecimal("50.0000").compareTo(msg.getFrozenAmountCents()));
            assertEquals(0, new BigDecimal("12.3456").compareTo(msg.getActualAmountCents()));

            String json = msg.toBillingSettledPayloadJson();
            JsonNode node = OBJECT_MAPPER.readTree(json);
            assertEquals("req-1", node.get("requestId").asText());
            assertEquals("ak-child", node.get("akCode").asText());
            assertEquals("ak-parent", node.get("parentAkCode").asText());
            assertEquals("2026-12", node.get("month").asText());
            assertEquals("50.0000", node.get("frozenAmount").asText());
            assertEquals("12.3456", node.get("actualAmount").asText());
            assertEquals(c[0], node.get("commitType").asText());
            assertEquals("UPSTREAM_USAGE", node.get("billingSource").asText());
        }
    }

    @Test
    public void testStreamMessageRejectsMalformedFields() {
        StreamMessageId id = new StreamMessageId(1L, 0L);

        assertThrowsIllegalArg(() -> QuotaCommitStreamMessage.parse(null, validFields()));
        assertThrowsIllegalArg(() -> QuotaCommitStreamMessage.parse(id, Collections.emptyMap()));

        Map<String, String> missingAk = validFields();
        missingAk.remove(QuotaCommitStreamMessage.FIELD_AK_CODE);
        assertThrowsIllegalArg(() -> QuotaCommitStreamMessage.parse(id, missingAk));

        Map<String, String> badMonth = validFields();
        badMonth.put(QuotaCommitStreamMessage.FIELD_MONTH, "2026-00");
        assertThrowsIllegalArg(() -> QuotaCommitStreamMessage.parse(id, badMonth));

        Map<String, String> negActual = validFields();
        negActual.put(QuotaCommitStreamMessage.FIELD_ACTUAL_AMT, "-1");
        assertThrowsIllegalArg(() -> QuotaCommitStreamMessage.parse(id, negActual));

        Map<String, String> overflowActual = validFields();
        overflowActual.put(QuotaCommitStreamMessage.FIELD_ACTUAL_AMT,
                String.valueOf(QuotaAmountConverter.MAX_LUA_SAFE_MICRO_CENTS + 1L));
        assertThrowsIllegalArg(() -> QuotaCommitStreamMessage.parse(id, overflowActual));

        Map<String, String> selfParent = validFields();
        selfParent.put(QuotaCommitStreamMessage.FIELD_PARENT_AK, "ak-child");
        assertThrowsIllegalArg(() -> QuotaCommitStreamMessage.parse(id, selfParent));

        Map<String, String> unknownType = validFields();
        unknownType.put(QuotaCommitStreamMessage.FIELD_COMMIT_TYPE, "UNKNOWN_TYPE");
        assertThrowsIllegalArg(() -> QuotaCommitStreamMessage.parse(id, unknownType));
    }

    @Test
    public void testOutboxBackoffAndTruncationAndEventIdLength() {
        QuotaBillingProperties.OutboxProperties outbox = new QuotaBillingProperties.OutboxProperties();
        assertEquals(5, outbox.resolveBackoffSeconds(1));
        assertEquals(30, outbox.resolveBackoffSeconds(2));
        assertEquals(120, outbox.resolveBackoffSeconds(3));
        assertEquals(600, outbox.resolveBackoffSeconds(4));
        assertEquals(1800, outbox.resolveBackoffSeconds(5));
        assertEquals(1800, outbox.resolveBackoffSeconds(6));

        StringBuilder longSb = new StringBuilder();
        for(int i = 0; i < 600; i++) {
            longSb.append('x');
        }
        String longText = longSb.toString();
        assertEquals(512, BillingOutboxRepo.truncateError(longText).length());
        assertEquals("", BillingOutboxRepo.truncateError(null));
        assertEquals(512, QuotaReconcileDiffRepo.truncateDetail(longText).length());
        assertEquals("", QuotaReconcileDiffRepo.truncateDetail(null));

        StringBuilder req64 = new StringBuilder();
        for(int i = 0; i < 64; i++) {
            req64.append('r');
        }
        String eventId1 = QuotaCommitStreamConsumer.buildOutboxEventId(req64.toString());
        String eventId2 = QuotaCommitStreamConsumer.buildOutboxEventId(req64.toString());
        assertEquals(64, eventId1.length());
        assertEquals(eventId1, eventId2);
        assertEquals("bs:short-req", QuotaCommitStreamConsumer.buildOutboxEventId("short-req"));
    }

    @Test
    public void testSafeTrimMinIdWatermarkAndOverflow() {
        StreamMessageId m1 = new StreamMessageId(1000L, 1L);
        StreamMessageId m2 = new StreamMessageId(1000L, 2L);
        StreamMessageId m3 = new StreamMessageId(1000L, 3L);

        // pending > 0 -> lowestId
        StreamGroup groupWithPending = new StreamGroup("cg", 1, 2, m3);
        PendingResult pendingResult = new PendingResult(2L, m2, m3, Collections.emptyMap());
        assertEquals(m2, QuotaStreamPelRecoveryTask.computeSafeTrimMinId(groupWithPending, pendingResult));

        // pending == 0 & lastDelivered != 0-0 -> nextStreamId(lastDelivered)
        PendingResult noPending = new PendingResult(0L, null, null, Collections.emptyMap());
        assertEquals(new StreamMessageId(1000L, 4L),
                QuotaStreamPelRecoveryTask.computeSafeTrimMinId(groupWithPending, noPending));

        // lastDelivered == 0-0 -> null
        StreamGroup freshGroup = new StreamGroup("cg", 0, 0, new StreamMessageId(0L, 0L));
        assertNull(QuotaStreamPelRecoveryTask.computeSafeTrimMinId(freshGroup, noPending));

        // id1 == Long.MAX_VALUE 进位保护
        assertEquals(new StreamMessageId(101L, 0L),
                QuotaStreamPelRecoveryTask.nextStreamId(new StreamMessageId(100L, Long.MAX_VALUE)));
        assertEquals(new StreamMessageId(1000L, 2L), QuotaStreamPelRecoveryTask.nextStreamId(m1));
    }

    private static Map<String, String> validFields() {
        Map<String, String> fields = new HashMap<>();
        fields.put(QuotaCommitStreamMessage.FIELD_REQUEST_ID, "req-1");
        fields.put(QuotaCommitStreamMessage.FIELD_AK_CODE, "ak-child");
        fields.put(QuotaCommitStreamMessage.FIELD_PARENT_AK, "ak-parent");
        fields.put(QuotaCommitStreamMessage.FIELD_MONTH, "2026-12");
        fields.put(QuotaCommitStreamMessage.FIELD_FROZEN_AMT, "500000");
        fields.put(QuotaCommitStreamMessage.FIELD_ACTUAL_AMT, "123456");
        fields.put(QuotaCommitStreamMessage.FIELD_COMMIT_TYPE, QuotaCommitStreamMessage.COMMIT_TYPE_NORMAL);
        fields.put(QuotaCommitStreamMessage.FIELD_BILLING_SOURCE, "UPSTREAM_USAGE");
        return fields;
    }

    private static void assertThrowsIllegalArg(Runnable runnable) {
        try {
            runnable.run();
            fail("Expected IllegalArgumentException");
        } catch (IllegalArgumentException expected) {
            // expected
        }
    }
}
