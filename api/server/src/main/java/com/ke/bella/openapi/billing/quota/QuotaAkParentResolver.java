package com.ke.bella.openapi.billing.quota;

import java.util.Collection;
import java.util.Map;

/**
 * 批量解析 AK 编码对应的父 AK 编码（用于在线对账定位子 AK 所属的 {@code {q:N}} 分片）。
 */
@FunctionalInterface
public interface QuotaAkParentResolver {

    /**
     * 批量查询 {@code akCode -> parentAkCode}（无父 AK 归一化为空串 {@code ""}）。
     */
    Map<String, String> resolveParentCodes(Collection<String> akCodes);
}
