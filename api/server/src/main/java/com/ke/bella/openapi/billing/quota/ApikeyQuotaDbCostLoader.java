package com.ke.bella.openapi.billing.quota;

import com.ke.bella.openapi.db.repo.ApikeyCostRepo;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;

/**
 * 基于 {@link ApikeyCostRepo} 的默认月度已用金额回源加载器。
 */
@Component
public class ApikeyQuotaDbCostLoader implements QuotaDbCostLoader {

    private final ApikeyCostRepo apikeyCostRepo;

    public ApikeyQuotaDbCostLoader(ApikeyCostRepo apikeyCostRepo) {
        if(apikeyCostRepo == null) {
            throw new IllegalArgumentException("apikeyCostRepo must not be null");
        }
        this.apikeyCostRepo = apikeyCostRepo;
    }

    @Override
    public BigDecimal loadMonthCostInCents(String akCode, String month) {
        BigDecimal cost = apikeyCostRepo.queryCost(akCode, month);
        return cost != null ? cost : BigDecimal.ZERO;
    }
}
