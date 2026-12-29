package com.ke.bella.openapi.billing.quota;

import org.apache.commons.lang3.StringUtils;

import java.util.regex.Pattern;

/**
 * 配额账本 Redis Key 与 ZSet Member 统一构造器。
 * <p>
 * 规范（对齐 RFC-001 V1.1 4.2）：
 * <ul>
 *     <li>账期月份全链路统一使用 {@code yyyy-MM}（与 {@code DateTimeUtils.getCurrentMonth()} 及 MySQL 保持 1:1 一致）；</li>
 *     <li>所有参与单条 Lua 原子脚本的 Key 均携带同一 {@code {q:N}} HashTag，保证 Redis Cluster 零 {@code CROSSSLOT}；</li>
 *     <li>SHADOW 模式统一追加 {@code shadow:} 前缀，与正式账本及 Stream 物理隔离。</li>
 * </ul>
 */
public final class QuotaRedisKeys {

    private static final String NORMAL_PREFIX = "quota:";
    private static final String SHADOW_PREFIX = "shadow:quota:";
    private static final String MEMBER_SEPARATOR = "|";

    private static final Pattern HASH_TAG_PATTERN = Pattern.compile("^\\{q:\\d+\\}$");
    private static final Pattern MONTH_PATTERN = Pattern.compile("^\\d{4}-(0[1-9]|1[0-2])$");

    private QuotaRedisKeys() {
    }

    /**
     * AK 月账本 Hash：{@code [shadow:]quota:{q:N}:{yyyy-MM}:bal:{akCode}}
     */
    public static String balanceKey(String hashTag, String month, String akCode, boolean shadow) {
        String validHashTag = requireValidHashTag(hashTag);
        String validMonth = requireValidMonth(month);
        String validAk = requireValidSegment(akCode, "akCode");
        return prefix(shadow) + validHashTag + ":" + validMonth + ":bal:" + validAk;
    }

    /**
     * 请求冻结凭证 Hash：{@code [shadow:]quota:{q:N}:{yyyy-MM}:req:{requestId}}
     */
    public static String requestKey(String hashTag, String month, String requestId, boolean shadow) {
        String validHashTag = requireValidHashTag(hashTag);
        String validMonth = requireValidMonth(month);
        String validRequestId = requireValidSegment(requestId, "requestId");
        return prefix(shadow) + validHashTag + ":" + validMonth + ":req:" + validRequestId;
    }

    /**
     * 僵尸扫描索引 ZSet：{@code [shadow:]quota:{q:N}:freeze:zset}
     */
    public static String freezeZSetKey(String hashTag, boolean shadow) {
        return prefix(shadow) + requireValidHashTag(hashTag) + ":freeze:zset";
    }

    /**
     * 结算落库队列 Stream：{@code [shadow:]quota:{q:N}:commit:stream}
     */
    public static String commitStreamKey(String hashTag, boolean shadow) {
        return prefix(shadow) + requireValidHashTag(hashTag) + ":commit:stream";
    }

    /**
     * 冷启动回源分布式锁：{@code [shadow:]quota:lock:init:{akCode}:{yyyy-MM}}（不参与 Lua，不受 Slot 限制）
     */
    public static String initLockKey(String akCode, String month, boolean shadow) {
        String validAk = requireValidSegment(akCode, "akCode");
        String validMonth = requireValidMonth(month);
        return prefix(shadow) + "lock:init:" + validAk + ":" + validMonth;
    }

    /**
     * Reaper 分片分布式锁：{@code [shadow:]quota:lock:reaper:{q:N}}（不参与 Lua，不受 Slot 限制）
     */
    public static String reaperLockKey(String hashTag, boolean shadow) {
        return prefix(shadow) + "lock:reaper:" + requireValidHashTag(hashTag);
    }

    /**
     * 过期索引 ZSet Member：{@code requestId|akCode|parentAkCode|yyyy-MM}
     */
    public static String zsetMember(String requestId, String akCode, String parentAkCode, String month) {
        String validRequestId = requireValidSegment(requestId, "requestId");
        String validAk = requireValidSegment(akCode, "akCode");
        String normalizedParent = normalizeParentAk(validAk, parentAkCode);
        String validMonth = requireValidMonth(month);
        return validRequestId + MEMBER_SEPARATOR + validAk + MEMBER_SEPARATOR + normalizedParent + MEMBER_SEPARATOR + validMonth;
    }

    /**
     * 严格解析过期索引 ZSet Member：{@code requestId|akCode|parentAkCode|yyyy-MM}。
     * <p>
     * 使用 {@code split("\\|", -1)} 保留空段，确保独立 AK 的空 {@code parentAkCode} 与非法末尾空段均被精确识别。
     */
    public static QuotaFreezeZSetMember parseZSetMember(String rawMember) {
        if(StringUtils.isBlank(rawMember)) {
            throw new IllegalArgumentException("zset member must not be blank");
        }
        String[] parts = rawMember.split("\\|", -1);
        if(parts.length != 4) {
            throw new IllegalArgumentException("zset member must have 4 segments separated by '|', got: " + rawMember);
        }
        String requestId = requireValidSegment(parts[0], "requestId");
        String akCode = requireValidSegment(parts[1], "akCode");
        String parentAkCode = normalizeParentAk(akCode, parts[2]);
        String month = requireValidMonth(parts[3]);
        return QuotaFreezeZSetMember.builder()
                .requestId(requestId)
                .akCode(akCode)
                .parentAkCode(parentAkCode)
                .month(month)
                .rawMember(rawMember)
                .build();
    }

    public static String childBalanceKey(QuotaRouteDecision route, String month) {
        requireRoute(route);
        String validAk = requireValidSegment(route.getAkCode(), "akCode");
        normalizeParentAk(validAk, route.getParentAkCode());
        return balanceKey(route.getHashTag(), month, validAk, route.isShadow());
    }

    /**
     * 返回父 AK 账本 Key；无父 AK 时返回 {@code null}（调用方不得往 Lua KEYS[] 传空串占位，避免 Cluster CROSSSLOT）。
     */
    public static String parentBalanceKey(QuotaRouteDecision route, String month) {
        requireRoute(route);
        String validAk = requireValidSegment(route.getAkCode(), "akCode");
        String normalizedParent = normalizeParentAk(validAk, route.getParentAkCode());
        if(normalizedParent.isEmpty()) {
            return null;
        }
        return balanceKey(route.getHashTag(), month, normalizedParent, route.isShadow());
    }

    public static String requestKey(QuotaRouteDecision route, String month, String requestId) {
        requireRoute(route);
        return requestKey(route.getHashTag(), month, requestId, route.isShadow());
    }

    public static String freezeZSetKey(QuotaRouteDecision route) {
        requireRoute(route);
        return freezeZSetKey(route.getHashTag(), route.isShadow());
    }

    public static String commitStreamKey(QuotaRouteDecision route) {
        requireRoute(route);
        return commitStreamKey(route.getHashTag(), route.isShadow());
    }

    public static String zsetMember(QuotaRouteDecision route, String requestId, String month) {
        requireRoute(route);
        return zsetMember(requestId, route.getAkCode(), route.getParentAkCode(), month);
    }

    private static String prefix(boolean shadow) {
        return shadow ? SHADOW_PREFIX : NORMAL_PREFIX;
    }

    private static void requireRoute(QuotaRouteDecision route) {
        if(route == null) {
            throw new IllegalArgumentException("route must not be null");
        }
    }

    private static String requireValidHashTag(String hashTag) {
        if(StringUtils.isBlank(hashTag)) {
            throw new IllegalArgumentException("hashTag must not be blank");
        }
        String trimmed = hashTag.trim();
        if(!HASH_TAG_PATTERN.matcher(trimmed).matches()) {
            throw new IllegalArgumentException("hashTag must match {q:N}, got: " + hashTag);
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

    private static String requireValidSegment(String value, String fieldName) {
        if(StringUtils.isBlank(value)) {
            throw new IllegalArgumentException(fieldName + " must not be blank");
        }
        String trimmed = value.trim();
        if(trimmed.contains(MEMBER_SEPARATOR)) {
            throw new IllegalArgumentException(fieldName + " must not contain '|', got: " + value);
        }
        return trimmed;
    }

    private static String normalizeParentAk(String akCode, String parentAkCode) {
        if(StringUtils.isBlank(parentAkCode)) {
            return "";
        }
        String trimmedParent = parentAkCode.trim();
        if(trimmedParent.contains(MEMBER_SEPARATOR)) {
            throw new IllegalArgumentException("parentAkCode must not contain '|', got: " + parentAkCode);
        }
        if(akCode.equals(trimmedParent)) {
            throw new IllegalArgumentException("parentAkCode must not equal akCode: " + akCode);
        }
        return trimmedParent;
    }
}
