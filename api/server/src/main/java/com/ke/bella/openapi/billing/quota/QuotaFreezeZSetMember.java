package com.ke.bella.openapi.billing.quota;

import lombok.Builder;
import lombok.Value;
import org.apache.commons.lang3.StringUtils;

/**
 * 僵尸扫描过期索引 ZSet Member 解析结果：{@code requestId|akCode|parentAkCode|yyyy-MM}。
 */
@Value
@Builder
public class QuotaFreezeZSetMember {

    String requestId;

    String akCode;

    String parentAkCode;

    String month;

    String rawMember;

    public boolean hasParent() {
        return StringUtils.isNotBlank(parentAkCode);
    }

    public String getRootAkCode() {
        return hasParent() ? parentAkCode : akCode;
    }
}
