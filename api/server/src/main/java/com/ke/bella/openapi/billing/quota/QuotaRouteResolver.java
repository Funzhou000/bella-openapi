package com.ke.bella.openapi.billing.quota;

import com.ke.bella.openapi.apikey.ApikeyInfo;
import org.apache.commons.lang3.StringUtils;
import org.springframework.stereotype.Component;

import java.util.Set;

/**
 * 配额分桶与灰度模式解析器。
 * <p>
 * 核心不变量：
 * 1. 同一 rootAkCode（父 AK 及其全部子 AK）永远落入同一个 Redis 分桶 {q:N} 与同一个 QuotaMode；
 * 2. 全局 mode == OFF 拥有最高紧急回滚优先级（白名单不可绕过），保障 30s 一键止血。
 */
@Component
public class QuotaRouteResolver {

    private final QuotaBillingProperties properties;

    public QuotaRouteResolver(QuotaBillingProperties properties) {
        if(properties == null) {
            throw new IllegalArgumentException("properties must not be null");
        }
        this.properties = properties;
    }

    public QuotaRouteDecision resolve(ApikeyInfo apikeyInfo) {
        if(apikeyInfo == null) {
            throw new IllegalArgumentException("apikeyInfo must not be null");
        }
        return resolve(apikeyInfo.getCode(), apikeyInfo.getParentCode());
    }

    public QuotaRouteDecision resolve(String akCode, String parentAkCode) {
        if(StringUtils.isBlank(akCode)) {
            throw new IllegalArgumentException("akCode must not be blank");
        }
        String normalizedAk = akCode.trim();
        String normalizedParent = StringUtils.isBlank(parentAkCode) ? "" : parentAkCode.trim();
        String rootAkCode = normalizedParent.isEmpty() ? normalizedAk : normalizedParent;
        int shard = computeShard(rootAkCode, properties.getEffectiveShardCount());
        String hashTag = "{q:" + shard + "}";
        QuotaMode mode = resolveMode(rootAkCode);

        return QuotaRouteDecision.builder()
                .akCode(normalizedAk)
                .parentAkCode(normalizedParent)
                .rootAkCode(rootAkCode)
                .shard(shard)
                .hashTag(hashTag)
                .mode(mode)
                .build();
    }

    /**
     * 使用 Math.floorMod 避免 hashCode() == Integer.MIN_VALUE 时 Math.abs() 产生负数分桶。
     */
    public static int computeShard(String rootAkCode, int shardCount) {
        if(StringUtils.isBlank(rootAkCode)) {
            throw new IllegalArgumentException("rootAkCode must not be blank");
        }
        if(shardCount <= 0) {
            throw new IllegalArgumentException("shardCount must be positive, got: " + shardCount);
        }
        return Math.floorMod(rootAkCode.hashCode(), shardCount);
    }

    public QuotaMode resolveMode(String rootAkCode) {
        if(StringUtils.isBlank(rootAkCode)) {
            throw new IllegalArgumentException("rootAkCode must not be blank");
        }
        QuotaMode globalMode = properties.getMode();
        // 1. 全局 OFF 具备最高紧急止血优先级，白名单与灰度百分比均不可绕过
        if(globalMode == null || globalMode == QuotaMode.OFF) {
            return QuotaMode.OFF;
        }
        // 2. 按 rootAkCode 精确白名单优先（ENFORCE 高于 SHADOW）
        Set<String> enforceWhitelist = properties.getEnforceWhitelist();
        if(enforceWhitelist != null && enforceWhitelist.contains(rootAkCode)) {
            return QuotaMode.ENFORCE;
        }
        Set<String> shadowWhitelist = properties.getShadowWhitelist();
        if(shadowWhitelist != null && shadowWhitelist.contains(rootAkCode)) {
            return QuotaMode.SHADOW;
        }
        // 3. 稳定哈希百分比灰度放量
        int bucket = Math.floorMod(rootAkCode.hashCode(), 100);
        if(bucket < properties.getEffectiveGrayPercent()) {
            return globalMode;
        }
        return QuotaMode.OFF;
    }
}
