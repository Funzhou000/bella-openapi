package com.ke.bella.openapi.billing.quota;

/**
 * Redis 配额熔断后的分级降级决策（RFC-001 V1.1 §7.2）。
 */
public enum QuotaFallbackAction {
    /**
     * 个人 / 低额试用或非白名单归属类型，直接返回 503。
     */
    FAIL_CLOSED,
    /**
     * 企业 org/system 且高于低额阈值，本地低水位令牌桶放行。
     */
    FAIL_OPEN_ALLOWED,
    /**
     * 企业 org/system 但触发单机本地低水位限流，返回 429。
     */
    FAIL_OPEN_RATE_LIMITED
}
