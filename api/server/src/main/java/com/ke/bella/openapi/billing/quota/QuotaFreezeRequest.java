package com.ke.bella.openapi.billing.quota;

import lombok.Builder;
import lombok.Value;

/**
 * 预冻结（FREEZE）请求参数（所有金额单位均为微厘）。
 */
@Value
@Builder
public class QuotaFreezeRequest {

    QuotaRouteDecision route;

    String requestId;

    String month;

    long frozenMicroCents;

    long childQuotaMicroCents;

    long parentQuotaMicroCents;

    long expireAtMs;
}
