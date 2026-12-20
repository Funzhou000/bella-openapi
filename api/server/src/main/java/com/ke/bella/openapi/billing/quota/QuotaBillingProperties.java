package com.ke.bella.openapi.billing.quota;

import lombok.Data;
import org.apache.commons.lang3.StringUtils;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * 配额防超扣与计费一致性 V1 动态配置。
 */
@Data
@Component
@ConfigurationProperties(prefix = "bella.quota.billing")
public class QuotaBillingProperties {

    private static final int FALLBACK_DEFAULT_MAX_OUTPUT_TOKENS = 4096;

    /**
     * 全局模式总开关。设为 OFF 时拥有最高回滚优先级，覆盖白名单与灰度百分比。
     */
    private QuotaMode mode = QuotaMode.OFF;

    /**
     * Redis Cluster HashTag 固定分桶数量（{q:0} ~ {q:shardCount-1}）。
     */
    private int shardCount = 64;

    /**
     * 按 rootAkCode 稳定哈希放量的百分比（0..100）。
     */
    private int grayPercent = 0;

    /**
     * 强制走 ENFORCE 的 rootAkCode 白名单（全局 mode != OFF 时生效）。
     */
    private Set<String> enforceWhitelist = new HashSet<>();

    /**
     * 强制走 SHADOW 的 rootAkCode 白名单（全局 mode != OFF 且未命中 enforceWhitelist 时生效）。
     */
    private Set<String> shadowWhitelist = new HashSet<>();

    /**
     * 请求未传 max_tokens / max_completion_tokens 时的全局默认输出封顶。
     */
    private int defaultMaxOutputTokens = FALLBACK_DEFAULT_MAX_OUTPUT_TOKENS;

    /**
     * 按模型名覆写默认输出封顶 Token 数。
     */
    private Map<String, Integer> modelDefaultMaxOutputTokens = new HashMap<>();

    /**
     * 单张多模态图片的固定输入估算 Token 数（避免按 Base64 字节长度误冻）。
     */
    private int imageFixedTokens = 1000;

    public int getEffectiveShardCount() {
        if(shardCount <= 0) {
            throw new IllegalArgumentException("shardCount must be positive, got: " + shardCount);
        }
        return shardCount;
    }

    public int getEffectiveGrayPercent() {
        if(grayPercent <= 0) {
            return 0;
        }
        return Math.min(grayPercent, 100);
    }

    public int resolveDefaultMaxOutputTokens(String model) {
        if(StringUtils.isNotBlank(model) && modelDefaultMaxOutputTokens != null) {
            Integer configured = modelDefaultMaxOutputTokens.get(model);
            if(configured != null && configured > 0) {
                return configured;
            }
        }
        return defaultMaxOutputTokens > 0 ? defaultMaxOutputTokens : FALLBACK_DEFAULT_MAX_OUTPUT_TOKENS;
    }
}
