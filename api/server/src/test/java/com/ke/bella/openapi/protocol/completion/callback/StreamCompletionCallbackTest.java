package com.ke.bella.openapi.protocol.completion.callback;

import com.ke.bella.openapi.EndpointProcessData;
import com.ke.bella.openapi.common.exception.BellaException;
import com.ke.bella.openapi.protocol.completion.StreamCompletionResponse;
import com.ke.bella.openapi.safety.ISafetyCheckService;
import com.ke.bella.openapi.safety.ISafetyResultStorage;
import com.ke.bella.openapi.safety.SafetyCheckRequest;
import org.junit.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import com.ke.bella.openapi.protocol.completion.CompletionResponse;
import com.ke.bella.openapi.protocol.completion.Message;
import com.ke.bella.openapi.protocol.log.EndpointLogger;

public class StreamCompletionCallbackTest {

    @Test
    public void safetyBlockSendsStandardErrorWithTopLevelSensitive() {
        CollectingStreamCompletionCallback callback = new CollectingStreamCompletionCallback();
        Map<String, Object> sensitive = new HashMap<>();
        sensitive.put("msg", "block");
        sensitive.put("trace_id", "trace_123");
        sensitive.put("results", new HashMap<>());

        callback.block(new BellaException.SafetyCheckException(sensitive));

        StreamCompletionResponse response = (StreamCompletionResponse) callback.events.get(0);
        assertEquals("content_filter", response.getChoices().get(0).getFinish_reason());
        assertEquals("内容未通过安全检查", response.getError().getMessage());
        assertEquals("safety_check", response.getError().getType());
        assertEquals("400", response.getError().getCode());
        assertEquals(Integer.valueOf(400), response.getError().getHttpCode());
        assertSame(sensitive, response.getSensitive());
        assertEquals("[DONE]", callback.events.get(1));
    }

    @Test
    public void doneDoesNotExposeResponseRiskDataOnSuccess() {
        Map<String, Object> riskData = new HashMap<>();
        riskData.put("msg", "warning");
        CollectingStreamCompletionCallback callback = new CollectingStreamCompletionCallback(new CollectingSafetyService(riskData));

        callback.done();

        assertEquals(1, callback.events.size());
        assertEquals("[DONE]", callback.events.get(0));
        assertTrue(callback.events.stream().noneMatch(event -> event instanceof StreamCompletionResponse
                && ((StreamCompletionResponse) event).getSensitive() != null));
        assertTrue(callback.processData.isQuotaStream());
        assertTrue(callback.processData.isQuotaStreamDone());
        assertFalse(callback.processData.isQuotaStreamAborted());
    }

    @Test
    public void midStreamFinishWithoutDoneLeavesQuotaStreamDoneFalseAndPreservesDeliveredChoices() {
        EndpointLogger mockLogger = mock(EndpointLogger.class);
        EndpointProcessData data = new EndpointProcessData();
        data.setRequestId("req_eof_abort");
        StreamCompletionCallback callback = new StreamCompletionCallback(null, data, null, mockLogger, null);

        callback.callback(textChunk("Bella"));
        callback.callback(textChunk(" gateway"));
        callback.finish();

        verify(mockLogger).log(data);
        assertTrue(data.isQuotaStream());
        assertFalse(data.isQuotaStreamDone());
        assertFalse(data.isQuotaStreamAborted());
        assertTrue(data.getResponse() instanceof CompletionResponse);
        CompletionResponse resp = (CompletionResponse) data.getResponse();
        assertNotNull(resp.getChoices());
        assertEquals("Bella gateway", resp.getChoices().get(0).content());
    }

    @Test
    public void midStreamFinishWithExceptionMarksQuotaStreamAbortedAndPreservesDeliveredChoices() {
        EndpointLogger mockLogger = mock(EndpointLogger.class);
        EndpointProcessData data = new EndpointProcessData();
        data.setRequestId("req_rst_abort");
        StreamCompletionCallback callback = new StreamCompletionCallback(null, data, null, mockLogger, null);

        callback.callback(textChunk("Bella"));
        callback.callback(textChunk(" streaming"));
        callback.finish(new BellaException.ChannelException(502, "connection reset"));

        verify(mockLogger).log(data);
        assertTrue(data.isQuotaStream());
        assertFalse(data.isQuotaStreamDone());
        assertTrue(data.isQuotaStreamAborted());
        CompletionResponse resp = (CompletionResponse) data.getResponse();
        assertNotNull(resp.getError());
        assertEquals("Bella streaming", resp.getChoices().get(0).content());
    }

    private static StreamCompletionResponse textChunk(String content) {
        return StreamCompletionResponse.builder()
                .id("chatcmpl-test")
                .model("mock-gpt-4o")
                .choices(java.util.Collections.singletonList(
                        StreamCompletionResponse.Choice.builder()
                                .index(0)
                                .delta(Message.builder().role("assistant").content(content).build())
                                .build()))
                .build();
    }

    private static class CollectingStreamCompletionCallback extends StreamCompletionCallback {
        private final List<Object> events = new ArrayList<>();

        CollectingStreamCompletionCallback() {
            this(null);
        }

        CollectingStreamCompletionCallback(ISafetyCheckService<SafetyCheckRequest.Chat> safetyService) {
            super(null, processData(), null, null, safetyService);
        }

        void block(BellaException.SafetyCheckException e) {
            handleBlock(e);
        }

        @Override
        public void send(Object data) {
            events.add(data);
        }

        private static EndpointProcessData processData() {
            EndpointProcessData processData = new EndpointProcessData();
            processData.setRequestId("req_123");
            return processData;
        }
    }

    private static class CollectingSafetyService implements ISafetyCheckService.IChatSafetyCheckService, ISafetyResultStorage {
        private final Object responseRiskData;

        CollectingSafetyService(Object responseRiskData) {
            this.responseRiskData = responseRiskData;
        }

        @Override
        public Object safetyCheck(SafetyCheckRequest.Chat request, boolean isMock) {
            return null;
        }

        @Override
        public void addRiskData(Object riskData, boolean isRequest) {
        }

        @Override
        public Object getRequestRiskData() {
            return null;
        }

        @Override
        public Object getResponseRiskData() {
            return responseRiskData;
        }
    }
}
