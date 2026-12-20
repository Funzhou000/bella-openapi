package com.ke.bella.openapi.billing.quota;

/**
 * 配额计费模式开关（按 rootAkCode 维度生效，保证同一父子 AK 树始终共用同一套账本）。
 */
public enum QuotaMode {
    /**
     * 关闭新链路，全量走老链路（MonthQuotaInterceptor + CostCounter）。
     * 全局模式设为 OFF 时具备最高紧急止血优先级，可一键绕过白名单回滚。
     */
    OFF,

    /**
     * 影子双跑：老链路掌握拦截权与真实记账权，新链路在隔离前缀旁路试跑且不写入正式 Stream。
     */
    SHADOW,

    /**
     * 正式生效：启用 Redis Lua 预冻结、统一结算与 Stream 异步落库。
     */
    ENFORCE
}
