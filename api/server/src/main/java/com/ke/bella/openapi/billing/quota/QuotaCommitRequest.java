package com.ke.bella.openapi.billing.quota;

import lombok.Builder;
import lombok.Value;

/**
 * 结算（COMMIT）请求参数（金额单位为微厘）。
 */
@Value
@Builder
public class QuotaCommitRequest {

    QuotaRouteDecision route;

    String requestId;

    String month;

    long actualMicroCents;

    String billingSource;

    String endpoint;

    String model;

    String channelCode;
}
