package com.ke.bella.openapi.service;

import com.alicp.jetcache.anno.CacheUpdate;
import com.ke.bella.openapi.db.repo.ApikeyCostRepo;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InOrder;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.lang.reflect.Method;
import java.math.BigDecimal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
public class ApikeyServiceRecordCostTest {

    @InjectMocks
    private ApikeyService apikeyService;

    @Mock
    private ApikeyCostRepo apikeyCostRepo;

    @Test
    @SuppressWarnings("deprecation")
    public void recordCostCallsAtomicIncrementThenQueriesUpdatedAmountWithoutInsert() {
        BigDecimal delta = new BigDecimal("2.5000");
        BigDecimal updated = new BigDecimal("12.5000");
        when(apikeyCostRepo.queryCost("ak-1", "2026-04")).thenReturn(updated);

        BigDecimal result = apikeyService.recordCost("ak-1", "2026-04", delta);

        assertThat(result).isEqualByComparingTo("12.5000");
        InOrder order = inOrder(apikeyCostRepo);
        order.verify(apikeyCostRepo).increment("ak-1", "2026-04", delta);
        order.verify(apikeyCostRepo).queryCost("ak-1", "2026-04");
        verify(apikeyCostRepo, never()).insert(anyString(), anyString());
    }

    @Test
    public void recordCostDeclaresReadCommittedIsolationAndCacheUpdate() throws Exception {
        Method method = ApikeyService.class.getMethod("recordCost", String.class, String.class, BigDecimal.class);

        Transactional tx = method.getAnnotation(Transactional.class);
        assertThat(tx).isNotNull();
        assertThat(tx.isolation()).isEqualTo(Isolation.READ_COMMITTED);

        CacheUpdate cacheUpdate = method.getAnnotation(CacheUpdate.class);
        assertThat(cacheUpdate).isNotNull();
        assertThat(cacheUpdate.name()).isEqualTo("apikey:cost:month:");
        assertThat(cacheUpdate.value()).isEqualTo("#result");
    }
}
