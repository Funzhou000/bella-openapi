package com.ke.bella.openapi.billing.quota;

import java.math.BigDecimal;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.regex.Pattern;

import org.apache.commons.lang3.StringUtils;
import org.redisson.api.StreamMessageId;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.ke.bella.openapi.db.repo.ApikeyCostLedgerRepo;

/**
 * Redis Stream 结算消息强类型 DTO，与 PR-2 Lua 脚本 {@code commit.lua} / {@code direct_commit.lua}
 * 写入的 8 个标准字段 1:1 对齐（并向后兼容 PR-4 可选扩展字段 {@code endpoint}/{@code model}/{@code channelCode}）。
 * <p>
 * 解析阶段执行严格前置校验：任何字段缺失、格式非法、越界或未知 {@code commitType} 均抛出
 * {@link IllegalArgumentException}，确保脏数据绝不进入 {@code INSERT IGNORE} 被静默吞掉。
 */
public final class QuotaCommitStreamMessage {

    public static final String FIELD_REQUEST_ID = "requestId";
    public static final String FIELD_AK_CODE = "akCode";
    public static final String FIELD_PARENT_AK = "parentAk";
    public static final String FIELD_MONTH = "month";
    public static final String FIELD_FROZEN_AMT = "frozenAmt";
    public static final String FIELD_ACTUAL_AMT = "actualAmt";
    public static final String FIELD_COMMIT_TYPE = "commitType";
    public static final String FIELD_BILLING_SOURCE = "billingSource";

    public static final String FIELD_ENDPOINT = "endpoint";
    public static final String FIELD_MODEL = "model";
    public static final String FIELD_CHANNEL_CODE = "channelCode";

    public static final String COMMIT_TYPE_NORMAL = "NORMAL";
    public static final String COMMIT_TYPE_LATE_COMMIT = "LATE_COMMIT";
    public static final String COMMIT_TYPE_DIRECT_NO_FREEZE = "DIRECT_NO_FREEZE";
    public static final String COMMIT_TYPE_ORPHAN_COMMIT = "ORPHAN_COMMIT";

    private static final int MAX_LEN_64 = 64;
    private static final int MAX_LEN_32 = 32;
    private static final Pattern MONTH_PATTERN = Pattern.compile("^\\d{4}-(0[1-9]|1[0-2])$");
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    private final StreamMessageId messageId;
    private final String requestId;
    private final String akCode;
    private final String parentAkCode;
    private final String month;
    private final long frozenMicroCents;
    private final long actualMicroCents;
    private final String commitType;
    private final String billingSource;
    private final String endpoint;
    private final String model;
    private final String channelCode;

    private QuotaCommitStreamMessage(StreamMessageId messageId,
            String requestId,
            String akCode,
            String parentAkCode,
            String month,
            long frozenMicroCents,
            long actualMicroCents,
            String commitType,
            String billingSource,
            String endpoint,
            String model,
            String channelCode) {
        this.messageId = messageId;
        this.requestId = requestId;
        this.akCode = akCode;
        this.parentAkCode = parentAkCode;
        this.month = month;
        this.frozenMicroCents = frozenMicroCents;
        this.actualMicroCents = actualMicroCents;
        this.commitType = commitType;
        this.billingSource = billingSource;
        this.endpoint = endpoint;
        this.model = model;
        this.channelCode = channelCode;
    }

    public static QuotaCommitStreamMessage parse(StreamMessageId messageId, Map<String, String> fields) {
        if(messageId == null) {
            throw new IllegalArgumentException("messageId must not be null");
        }
        if(fields == null || fields.isEmpty()) {
            throw new IllegalArgumentException("stream message fields must not be empty, messageId=" + messageId);
        }

        String requestId = requireNonBlankMaxLen(fields.get(FIELD_REQUEST_ID), FIELD_REQUEST_ID, MAX_LEN_64);
        String akCode = requireNonBlankMaxLen(fields.get(FIELD_AK_CODE), FIELD_AK_CODE, MAX_LEN_64);
        String parentAkCode = optionalMaxLen(fields.get(FIELD_PARENT_AK), FIELD_PARENT_AK, MAX_LEN_64);
        if(akCode.equals(parentAkCode)) {
            throw new IllegalArgumentException("parentAk must not equal akCode: " + akCode);
        }
        String month = requireValidMonth(fields.get(FIELD_MONTH));
        long frozenMicroCents = requireSafeMicroCents(fields.get(FIELD_FROZEN_AMT), FIELD_FROZEN_AMT);
        long actualMicroCents = requireSafeMicroCents(fields.get(FIELD_ACTUAL_AMT), FIELD_ACTUAL_AMT);
        String commitType = requireNonBlankMaxLen(fields.get(FIELD_COMMIT_TYPE), FIELD_COMMIT_TYPE, MAX_LEN_32);
        // 校验 commitType 合法性
        resolveLedgerStatus(commitType);
        String billingSource = requireNonBlankMaxLen(fields.get(FIELD_BILLING_SOURCE), FIELD_BILLING_SOURCE, MAX_LEN_32);

        String endpoint = optionalMaxLen(fields.get(FIELD_ENDPOINT), FIELD_ENDPOINT, MAX_LEN_64);
        String model = optionalMaxLen(fields.get(FIELD_MODEL), FIELD_MODEL, MAX_LEN_64);
        String channelCode = optionalMaxLen(fields.get(FIELD_CHANNEL_CODE), FIELD_CHANNEL_CODE, MAX_LEN_64);

        return new QuotaCommitStreamMessage(messageId, requestId, akCode, parentAkCode, month,
                frozenMicroCents, actualMicroCents, commitType, billingSource, endpoint, model, channelCode);
    }

    public static byte resolveLedgerStatus(String commitType) {
        if(commitType == null) {
            throw new IllegalArgumentException("commitType must not be null");
        }
        switch (commitType) {
            case COMMIT_TYPE_NORMAL:
                return ApikeyCostLedgerRepo.STATUS_NORMAL;
            case COMMIT_TYPE_LATE_COMMIT:
                return ApikeyCostLedgerRepo.STATUS_LATE_COMMIT;
            case COMMIT_TYPE_DIRECT_NO_FREEZE:
                return ApikeyCostLedgerRepo.STATUS_DIRECT_NO_FREEZE;
            case COMMIT_TYPE_ORPHAN_COMMIT:
                return ApikeyCostLedgerRepo.STATUS_ORPHAN_COMMIT;
            default:
                throw new IllegalArgumentException("Unsupported commitType: " + commitType);
        }
    }

    public byte resolveLedgerStatus() {
        return resolveLedgerStatus(commitType);
    }

    public boolean hasParentAk() {
        return !parentAkCode.isEmpty();
    }

    public BigDecimal getFrozenAmountCents() {
        return QuotaAmountConverter.microCentsToCents(frozenMicroCents);
    }

    public BigDecimal getActualAmountCents() {
        return QuotaAmountConverter.microCentsToCents(actualMicroCents);
    }

    public String toBillingSettledPayloadJson() {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("requestId", requestId);
        payload.put("akCode", akCode);
        payload.put("parentAkCode", parentAkCode);
        payload.put("month", month);
        payload.put("frozenAmount", getFrozenAmountCents().toPlainString());
        payload.put("actualAmount", getActualAmountCents().toPlainString());
        payload.put("commitType", commitType);
        payload.put("billingSource", billingSource);
        try {
            return OBJECT_MAPPER.writeValueAsString(payload);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize BILLING_SETTLED payload for requestId=" + requestId, e);
        }
    }

    public StreamMessageId getMessageId() {
        return messageId;
    }

    public String getRequestId() {
        return requestId;
    }

    public String getAkCode() {
        return akCode;
    }

    public String getParentAkCode() {
        return parentAkCode;
    }

    public String getMonth() {
        return month;
    }

    public long getFrozenMicroCents() {
        return frozenMicroCents;
    }

    public long getActualMicroCents() {
        return actualMicroCents;
    }

    public String getCommitType() {
        return commitType;
    }

    public String getBillingSource() {
        return billingSource;
    }

    public String getEndpoint() {
        return endpoint;
    }

    public String getModel() {
        return model;
    }

    public String getChannelCode() {
        return channelCode;
    }

    private static String requireNonBlankMaxLen(String value, String fieldName, int maxLen) {
        if(StringUtils.isBlank(value)) {
            throw new IllegalArgumentException(fieldName + " must not be blank");
        }
        String trimmed = value.trim();
        if(trimmed.length() > maxLen) {
            throw new IllegalArgumentException(fieldName + " length exceeds " + maxLen + ": " + trimmed.length());
        }
        return trimmed;
    }

    private static String optionalMaxLen(String value, String fieldName, int maxLen) {
        if(StringUtils.isBlank(value)) {
            return "";
        }
        String trimmed = value.trim();
        if(trimmed.length() > maxLen) {
            throw new IllegalArgumentException(fieldName + " length exceeds " + maxLen + ": " + trimmed.length());
        }
        return trimmed;
    }

    private static String requireValidMonth(String month) {
        if(StringUtils.isBlank(month)) {
            throw new IllegalArgumentException("month must not be blank");
        }
        String trimmed = month.trim();
        if(!MONTH_PATTERN.matcher(trimmed).matches()) {
            throw new IllegalArgumentException("month must match yyyy-MM, got: " + month);
        }
        return trimmed;
    }

    private static long requireSafeMicroCents(String rawValue, String fieldName) {
        if(StringUtils.isBlank(rawValue)) {
            throw new IllegalArgumentException(fieldName + " must not be blank");
        }
        long parsed;
        try {
            parsed = Long.parseLong(rawValue.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(fieldName + " is not a valid integer: " + rawValue, e);
        }
        if(parsed < 0L || parsed > QuotaAmountConverter.MAX_LUA_SAFE_MICRO_CENTS) {
            throw new IllegalArgumentException(fieldName + " out of safe range [0, "
                    + QuotaAmountConverter.MAX_LUA_SAFE_MICRO_CENTS + "]: " + parsed);
        }
        return parsed;
    }
}
