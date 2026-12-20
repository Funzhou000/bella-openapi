package com.ke.bella.openapi.billing.quota;

import lombok.Builder;
import lombok.Value;
import org.apache.commons.lang3.StringUtils;

/**
 * 单次请求的配额分桶与灰度路由决策（不可变值对象）。
 */
@Value
@Builder
public class QuotaRouteDecision {

    /**
     * 发起请求的 AK 编码（子 AK 或独立 AK）。
     */
    String akCode;

    /**
     * 父 AK 编码；无父 AK 时归一化为空串 ""。
     */
    String parentAkCode;

    /**
     * 根 AK 编码（有父 AK 则取 parentAkCode，否则取 akCode）。
     */
    String rootAkCode;

    /**
     * 基于 rootAkCode 稳定计算的 Redis 分桶号：[0, shardCount)。
     */
    int shard;

    /**
     * Redis Cluster 同槽 HashTag，格式为 "{q:N}"。
     */
    String hashTag;

    /**
     * 本次请求命中的计费模式。
     */
    QuotaMode mode;

    public boolean isOff() {
        return mode == QuotaMode.OFF;
    }

    public boolean isShadow() {
        return mode == QuotaMode.SHADOW;
    }

    public boolean isEnforce() {
        return mode == QuotaMode.ENFORCE;
    }

    public boolean hasParent() {
        return StringUtils.isNotBlank(parentAkCode);
    }
}
