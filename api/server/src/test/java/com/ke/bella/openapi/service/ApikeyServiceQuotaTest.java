package com.ke.bella.openapi.service;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.Method;
import java.math.BigDecimal;

import okhttp3.Route;
import org.junit.Before;
import org.junit.Test;
import org.springframework.context.ApplicationContext;
import org.springframework.test.util.ReflectionTestUtils;

import com.alicp.jetcache.anno.CacheInvalidate;
import com.alicp.jetcache.anno.CacheUpdate;
import com.alicp.jetcache.anno.Cached;
import com.ke.bella.openapi.apikey.ApikeyInfo;
import com.ke.bella.openapi.billing.quota.QuotaBalanceSnapshot;
import com.ke.bella.openapi.billing.quota.QuotaBillingProperties;
import com.ke.bella.openapi.billing.quota.QuotaMode;
import com.ke.bella.openapi.billing.quota.QuotaRouteDecision;
import com.ke.bella.openapi.billing.quota.QuotaRouteResolver;
import com.ke.bella.openapi.billing.quota.RedisQuotaLedgerService;
import com.ke.bella.openapi.db.repo.ApikeyCostRepo;
import com.ke.bella.openapi.db.repo.ApikeyRepo;
import com.ke.bella.openapi.utils.DateTimeUtils;

/**
 * {@link ApikeyService} 配额读写切流与 {@code @CacheUpdate} 废除单元测试。
 */
public class ApikeyServiceQuotaTest {

    private ApikeyService apikeyService;
    private ApikeyService proxySelf;
    private ApikeyCostRepo apikeyCostRepo;
    private ApikeyRepo apikeyRepo;
    private ApplicationContext applicationContext;
    private QuotaBillingProperties properties;
    private QuotaRouteResolver routeResolver;
    private RedisQuotaLedgerService ledgerService;

    @Before
    public void setUp() {
        apikeyService = new ApikeyService();
        proxySelf = mock(ApikeyService.class);
        apikeyCostRepo = mock(ApikeyCostRepo.class);
        apikeyRepo = mock(ApikeyRepo.class);
        applicationContext = mock(ApplicationContext.class);
        properties = new QuotaBillingProperties();
        properties.setMode(QuotaMode.ENFORCE);
        properties.setGrayPercent(100);
        properties.setShardCount(64);
        routeResolver = new QuotaRouteResolver(properties);
        ledgerService = mock(RedisQuotaLedgerService.class);

        when(applicationContext.getBean(ApikeyService.class)).thenReturn(proxySelf);

        ReflectionTestUtils.setField(apikeyService, "apikeyCostRepo", apikeyCostRepo);
        ReflectionTestUtils.setField(apikeyService, "apikeyRepo", apikeyRepo);
        ReflectionTestUtils.setField(apikeyService, "applicationContext", applicationContext);
        ReflectionTestUtils.setField(apikeyService, "quotaBillingProperties", properties);
        ReflectionTestUtils.setField(apikeyService, "quotaRouteResolver", routeResolver);
        ReflectionTestUtils.setField(apikeyService, "redisQuotaLedgerService", ledgerService);
    }

    @Test
    public void recordCost_removesCacheUpdateAndUsesCacheInvalidate() throws Exception {
        Method recordCost = ApikeyService.class.getMethod("recordCost", String.class, String.class, BigDecimal.class);
        assertNull("recordCost must NOT carry @CacheUpdate (prevents cache inversion)",
                recordCost.getAnnotation(CacheUpdate.class));
        CacheInvalidate invalidate = recordCost.getAnnotation(CacheInvalidate.class);
        assertNotNull("recordCost should carry @CacheInvalidate for OFF/SHADOW cache refresh", invalidate);
        assertEquals("apikey:cost:month:", invalidate.name());
    }

    @Test
    public void loadCost_movesCachedAnnotationToLoadLegacyCost() throws Exception {
        Method loadCost = ApikeyService.class.getMethod("loadCost", String.class, String.class);
        assertNull("loadCost must NOT carry @Cached (would intercept ENFORCE before routing to Redis)",
                loadCost.getAnnotation(Cached.class));

        Method loadLegacyCost = ApikeyService.class.getMethod("loadLegacyCost", String.class, String.class);
        Cached cached = loadLegacyCost.getAnnotation(Cached.class);
        assertNotNull("loadLegacyCost must carry @Cached for OFF/SHADOW mode", cached);
        assertEquals("apikey:cost:month:", cached.name());
    }

    @Test
    public void loadAdmissionAndConfirmedCost_enforceReadsRedisAndHistoricalMonthFallsBackToLegacy() {
        String currentMonth = DateTimeUtils.getCurrentMonth();
        QuotaRouteDecision expectedRoute = routeResolver.resolve("ak-child", "ak-parent");
        when(ledgerService.readBalance(expectedRoute, "ak-child", currentMonth)).thenReturn(
                QuotaBalanceSnapshot.builder()
                        .akCode("ak-child")
                        .month(currentMonth)
                        .usedMicroCents(123_400L)     // 12.3400 分
                        .frozenMicroCents(50_000L)    //  5.0000 分
                        .build());

        BigDecimal admissionCost = apikeyService.loadAdmissionCost("ak-child", "ak-parent", currentMonth);
        BigDecimal confirmedCost = apikeyService.loadConfirmedCost("ak-child", "ak-parent", currentMonth);

        assertEquals(0, new BigDecimal("17.3400").compareTo(admissionCost));
        assertEquals(0, new BigDecimal("12.3400").compareTo(confirmedCost));
        verify(proxySelf, never()).loadLegacyCost(anyString(), anyString());

        // 历史月份直接走 legacy 代理，绝不污染 Redis
        when(proxySelf.loadLegacyCost("ak-child", "2024-01")).thenReturn(new BigDecimal("88.5000"));
        BigDecimal historical = apikeyService.loadAdmissionCost("ak-child", "ak-parent", "2024-01");
        assertEquals(0, new BigDecimal("88.5000").compareTo(historical));
        verify(proxySelf, times(1)).loadLegacyCost("ak-child", "2024-01");
    }

    @Test
    public void loadCost_offAndShadowUseLegacyProxyAndEnforceResolvesParentCode() {
        String currentMonth = DateTimeUtils.getCurrentMonth();
        when(proxySelf.loadLegacyCost("ak-child", currentMonth)).thenReturn(new BigDecimal("15.0000"));

        properties.setMode(QuotaMode.OFF);
        BigDecimal offCost = apikeyService.loadCost("ak-child", currentMonth);
        assertEquals(0, new BigDecimal("15.0000").compareTo(offCost));
        verify(proxySelf, times(1)).loadLegacyCost("ak-child", currentMonth);
        verify(apikeyRepo, never()).queryByCode(anyString());
        verify(ledgerService, never()).readBalance(any(QuotaRouteDecision.class), anyString(), anyString());

        properties.setMode(QuotaMode.SHADOW);
        BigDecimal shadowCost = apikeyService.loadAdmissionCost("ak-child", "ak-parent", currentMonth);
        assertEquals(0, new BigDecimal("15.0000").compareTo(shadowCost));
        verify(proxySelf, times(2)).loadLegacyCost("ak-child", currentMonth);
        verify(ledgerService, never()).readBalance(any(QuotaRouteDecision.class), anyString(), anyString());

        properties.setMode(QuotaMode.ENFORCE);
        when(apikeyRepo.queryByCode("ak-child")).thenReturn(ApikeyInfo.builder().code("ak-child").parentCode("ak-parent").build());
        QuotaRouteDecision decision = routeResolver.resolve("ak-child", "ak-parent");
        when(ledgerService.readBalance(decision, "ak-child", currentMonth)).thenReturn(
                QuotaBalanceSnapshot.builder()
                        .akCode("ak-child")
                        .month(currentMonth)
                        .usedMicroCents(30_000L)     // 3.0000 分
                        .frozenMicroCents(90_000L)    // 9.0000 分
                        .build());
        BigDecimal enforceCost = apikeyService.loadCost("ak-child", currentMonth);
        assertEquals(0, new BigDecimal("3.0000").compareTo(enforceCost));
        verify(proxySelf, times(2)).loadLegacyCost(anyString(), anyString());
    }
}
