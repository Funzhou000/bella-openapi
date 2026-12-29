package com.ke.bella.openapi.billing.quota;

import java.math.BigDecimal;

import lombok.Builder;
import lombok.Value;

/**
 * 第 3 层外账缺失幂等补账请求（单位：分）。
 */
@Value
@Builder
public class QuotaBackfillRequest {

    String requestId;

    String akCode;

    String parentAkCode;

    String month;

    BigDecimal actualAmountCents;

    String endpoint;

    String model;

    String channelCode;

    String reason;
}
