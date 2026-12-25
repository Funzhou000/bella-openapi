package com.ke.bella.openapi.billing.quota;

import lombok.Builder;
import lombok.Value;

/**
 * 非 Chat 端点无冻结直接入账（DIRECT_COMMIT）请求参数（金额单位为微厘）。
 */
@Value
@Builder
public class QuotaDirectCommitRequest {

    QuotaRouteDecision route;

    String requestId;

    String month;

    long actualMicroCents;

    String billingSource;

    String endpoint;

    String model;

    String channelCode;
}
