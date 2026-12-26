package com.ke.bella.openapi.protocol.log;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Collections;

import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.InOrder;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

import com.ke.bella.openapi.EndpointProcessData;
import com.ke.bella.openapi.billing.quota.QuotaSettlementService;
import com.lmax.disruptor.RingBuffer;

@RunWith(MockitoJUnitRunner.class)
public class EndpointLoggerTest {

    @Mock
    private RingBuffer<LogEvent> ringBuffer;

    @InjectMocks
    private EndpointLogger endpointLogger;

    private LogEvent sharedEvent;

    @Before
    public void setUp() throws Exception {
        sharedEvent = new LogEvent();
        java.util.List<EndpointLogHandler> handlers = Collections.emptyList();
        java.lang.reflect.Field handlersField = EndpointLogger.class.getDeclaredField("logHandlers");
        handlersField.setAccessible(true);
        handlersField.set(endpointLogger, handlers);
        java.lang.reflect.Field logRepoField = EndpointLogger.class.getDeclaredField("logRepo");
        logRepoField.setAccessible(true);
        logRepoField.set(endpointLogger, "consoleLogRepo");
        endpointLogger.init();
    }

    @Test
    public void testCostOnlyResetOnReuse() {
        when(ringBuffer.next()).thenReturn(0L);
        when(ringBuffer.get(0L)).thenReturn(sharedEvent);

        EndpointProcessData batchLog = EndpointProcessData.builder()
                .batch(true)
                .endpoint("/v1/chat/completions")
                .build();
        endpointLogger.log(batchLog);
        assertTrue(sharedEvent.isCostOnly());

        EndpointProcessData normalLog = EndpointProcessData.builder()
                .batch(false)
                .overrideInnerLog(false)
                .endpoint("/v1/chat/completions")
                .build();
        endpointLogger.log(normalLog);
        assertFalse(sharedEvent.isCostOnly());
    }

    @Test
    public void testCostOnlySetWhenConditionMet() {
        when(ringBuffer.next()).thenReturn(0L);
        when(ringBuffer.get(0L)).thenReturn(sharedEvent);

        EndpointProcessData normalLog = EndpointProcessData.builder()
                .batch(false)
                .overrideInnerLog(false)
                .endpoint("/v1/chat/completions")
                .build();
        endpointLogger.log(normalLog);
        assertFalse(sharedEvent.isCostOnly());

        EndpointProcessData overrideLog = EndpointProcessData.builder()
                .overrideInnerLog(true)
                .endpoint("/v1/chat/completions")
                .build();
        endpointLogger.log(overrideLog);
        assertTrue(sharedEvent.isCostOnly());
    }

    @Test
    public void testQuotaSettlementRunsAfterHandlerAndBeforeDisruptorPublish() throws Exception {
        EndpointLogHandler mockHandler = mock(EndpointLogHandler.class);
        when(mockHandler.endpoint()).thenReturn("/v1/chat/completions");
        QuotaSettlementService mockSettlement = mock(QuotaSettlementService.class);

        java.lang.reflect.Field handlersField = EndpointLogger.class.getDeclaredField("logHandlers");
        handlersField.setAccessible(true);
        handlersField.set(endpointLogger, Collections.singletonList(mockHandler));
        java.lang.reflect.Field settlementField = EndpointLogger.class.getDeclaredField("quotaSettlementService");
        settlementField.setAccessible(true);
        settlementField.set(endpointLogger, mockSettlement);
        endpointLogger.init();

        when(ringBuffer.next()).thenReturn(7L);
        when(ringBuffer.get(7L)).thenReturn(sharedEvent);

        EndpointProcessData data = EndpointProcessData.builder()
                .endpoint("/v1/chat/completions")
                .requestId("req-order-1")
                .build();
        endpointLogger.log(data);

        InOrder order = inOrder(mockHandler, mockSettlement, ringBuffer);
        order.verify(mockHandler).process(data);
        order.verify(mockSettlement).settle(data);
        order.verify(ringBuffer).publish(7L);

        // mock 请求不进入结算也不发布 Disruptor
        EndpointProcessData mockReq = EndpointProcessData.builder()
                .endpoint("/v1/chat/completions")
                .isMock(true)
                .build();
        endpointLogger.log(mockReq);
        verify(mockSettlement, never()).settle(mockReq);
    }
}
