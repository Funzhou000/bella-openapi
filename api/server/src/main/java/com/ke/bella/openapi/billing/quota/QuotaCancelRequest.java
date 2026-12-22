package com.ke.bella.openapi.billing.quota;

import lombok.Builder;
import lombok.Value;

/**
 * 取消冻结（CANCEL / CANCEL_ZOMBIE）请求参数。
 */
@Value
@Builder
public class QuotaCancelRequest {

    QuotaRouteDecision route;

    String requestId;

    String month;

    boolean zombie;

    long nowMs;
}
