package com.ke.bella.openapi.billing.quota;

import static com.ke.bella.openapi.Tables.APIKEY;

import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;

import org.apache.commons.lang3.StringUtils;
import org.jooq.DSLContext;
import org.jooq.Record2;
import org.jooq.Result;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/**
 * 基于 jOOQ 查询 {@code apikey} 表的默认父 AK 关系解析器。
 * <p>
 * 刻意不过滤 {@code status}（包含 {@code inactive}），确保当月有消费后被禁用的子 AK 仍能路由至正确分片完成对账。
 */
@Component
public class ApikeyQuotaParentResolver implements QuotaAkParentResolver {

    private final DSLContext db;

    @Autowired
    public ApikeyQuotaParentResolver(DSLContext db) {
        if(db == null) {
            throw new IllegalArgumentException("db must not be null");
        }
        this.db = db;
    }

    @Override
    public Map<String, String> resolveParentCodes(Collection<String> akCodes) {
        if(akCodes == null || akCodes.isEmpty()) {
            return Collections.emptyMap();
        }
        Set<String> cleaned = new LinkedHashSet<>();
        for(String akCode : akCodes) {
            if(StringUtils.isNotBlank(akCode)) {
                cleaned.add(akCode.trim());
            }
        }
        if(cleaned.isEmpty()) {
            return Collections.emptyMap();
        }

        Result<Record2<String, String>> rows = db.select(APIKEY.CODE, APIKEY.PARENT_CODE)
                .from(APIKEY)
                .where(APIKEY.CODE.in(cleaned))
                .fetch();
        Map<String, String> result = new LinkedHashMap<>();
        for(Record2<String, String> row : rows) {
            String code = row.value1();
            if(StringUtils.isNotBlank(code)) {
                String parentCode = row.value2();
                result.put(code.trim(), StringUtils.isBlank(parentCode) ? "" : parentCode.trim());
            }
        }
        return result;
    }
}
