package com.ke.bella.openapi.billing.quota;

import com.ke.bella.openapi.protocol.completion.CompletionPriceInfo;
import com.ke.bella.openapi.protocol.completion.CompletionRequest;
import com.ke.bella.openapi.protocol.completion.CompletionResponse;
import com.ke.bella.openapi.protocol.completion.Message;
import com.ke.bella.openapi.tables.pojos.ChannelDB;
import com.ke.bella.openapi.utils.JacksonUtils;
import org.junit.Before;
import org.junit.Test;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * QuotaEstimator 单元测试。
 */
public class QuotaEstimatorTest {

    private QuotaBillingProperties properties;
    private QuotaEstimator estimator;

    @Before
    public void setUp() {
        properties = new QuotaBillingProperties();
        properties.setDefaultMaxOutputTokens(4096);
        properties.setImageFixedTokens(1000);
        Map<String, Integer> modelDefaults = new HashMap<>();
        modelDefaults.put("reasoning-max", 8192);
        properties.setModelDefaultMaxOutputTokens(modelDefaults);
        estimator = new QuotaEstimator(properties);
    }

    @Test
    public void testResolveMaxOutputTokens_PriorityAndMultipleN() {
        // 1. 无任何参数 -> 全局默认 4096
        CompletionRequest empty = new CompletionRequest();
        assertEquals(4096, estimator.resolveMaxOutputTokens(empty, "gpt-4o"));

        // 2. 命中模型覆写 -> 8192
        assertEquals(8192, estimator.resolveMaxOutputTokens(empty, "reasoning-max"));

        // 3. max_tokens 优于模型默认
        CompletionRequest withMaxTokens = new CompletionRequest();
        withMaxTokens.setMax_tokens(512);
        assertEquals(512, estimator.resolveMaxOutputTokens(withMaxTokens, "reasoning-max"));

        // 4. extra_body.max_completion_tokens 优于 max_tokens
        withMaxTokens.setExtraBodyField("max_completion_tokens", 1024);
        assertEquals(1024, estimator.resolveMaxOutputTokens(withMaxTokens, "reasoning-max"));

        // 5. 支持数字字符串形式 + n > 1 倍增
        CompletionRequest withStringAndN = new CompletionRequest();
        withStringAndN.setExtraBodyField("max_completion_tokens", "300");
        withStringAndN.setN(3);
        assertEquals(900, estimator.resolveMaxOutputTokens(withStringAndN, "gpt-4o"));

        // 6. 非法值/负数回退到 max_tokens 或默认值
        CompletionRequest invalidExtra = new CompletionRequest();
        invalidExtra.setMax_tokens(256);
        invalidExtra.setExtraBodyField("max_completion_tokens", -10);
        assertEquals(256, estimator.resolveMaxOutputTokens(invalidExtra, "gpt-4o"));
    }

    @Test
    public void testEstimateChannelCostCents_TieredPricingExactMath() {
        CompletionPriceInfo priceInfo = JacksonUtils.deserialize(
                buildTieredPriceJson("1.00", "2.00", "3.00", "6.00"),
                CompletionPriceInfo.class);

        // 命中第一档 (0, 1000]：500 * 1/1000 + 200 * 2/1000 = 0.5 + 0.4 = 0.9 分
        BigDecimal lowTier = estimator.estimateChannelCostCents(priceInfo, 500, 200);
        assertEquals(0, new BigDecimal("0.9").compareTo(lowTier));

        // 命中第二档 (1000, MAX]：2000 * 3/1000 + 1000 * 6/1000 = 6.0 + 6.0 = 12.0 分
        BigDecimal highTier = estimator.estimateChannelCostCents(priceInfo, 2000, 1000);
        assertEquals(0, new BigDecimal("12.0").compareTo(highTier));
    }

    @Test
    public void testEstimateInputTokens_TextAndTools() {
        Message systemMsg = Message.builder().role("system").content("You are helpful.").build();
        Message userMsg = Message.builder().role("user").content("你好世界 Hello").build();
        Message.Function fn = Message.Function.builder()
                .name("get_weather")
                .description("Query current weather for a city")
                .build();
        Message.Tool tool = Message.Tool.builder().type("function").function(fn).build();

        CompletionRequest withoutTools = CompletionRequest.builder()
                .messages(Arrays.asList(systemMsg, userMsg))
                .build();
        CompletionRequest withTools = CompletionRequest.builder()
                .messages(Arrays.asList(systemMsg, userMsg))
                .tools(Collections.singletonList(tool))
                .build();

        int tokensWithoutTools = estimator.estimateInputTokens(withoutTools);
        int tokensWithTools = estimator.estimateInputTokens(withTools);

        assertTrue("text tokens should be positive", tokensWithoutTools > 0);
        assertTrue("tools definition should increase estimated input tokens", tokensWithTools > tokensWithoutTools);
        assertEquals(0, estimator.estimateInputTokens(null));
    }

    @Test
    public void testEstimateMaxFrozenMicroCents_EmptyOrNonBillableChannelsReturnZero() {
        CompletionRequest req = CompletionRequest.builder()
                .messages(Collections.singletonList(Message.builder().role("user").content("hi").build()))
                .max_tokens(100)
                .build();

        assertEquals(0L, estimator.estimateMaxFrozenMicroCents(req, "gpt-4o", Collections.emptyList()));
        assertEquals(0L, estimator.estimateMaxFrozenMicroCents(null, "gpt-4o",
                Collections.singletonList(buildChannel("ch-1", (byte) 1, buildSimplePriceJson("1", "2")))));

        ChannelDB freeChannel = buildChannel("ch-free", (byte) 0, buildSimplePriceJson("100", "200"));
        ChannelDB brokenChannel = buildChannel("ch-broken", (byte) 1, "{not-valid-json");
        assertEquals(0L, estimator.estimateMaxFrozenMicroCents(req, "gpt-4o", Arrays.asList(freeChannel, brokenChannel)));
    }

    @Test
    public void testEstimateInputTokens_2MBBase64ImageNotOverFrozen() {
        Map<String, Object> textPart = new HashMap<>();
        textPart.put("type", "text");
        textPart.put("text", "Describe this image");

        Map<String, Object> imageUrl = new HashMap<>();
        imageUrl.put("url", buildBase64Image(2 * 1024 * 1024));

        Map<String, Object> imagePart = new HashMap<>();
        imagePart.put("type", "image_url");
        imagePart.put("image_url", imageUrl);

        Message userMsg = Message.builder()
                .role("user")
                .content(Arrays.asList(textPart, imagePart))
                .build();

        CompletionRequest req = CompletionRequest.builder()
                .messages(Collections.singletonList(userMsg))
                .build();

        int estTokens = estimator.estimateInputTokens(req);
        assertTrue("Expected estimated input tokens in [1000, 1100], got: " + estTokens,
                estTokens >= 1000 && estTokens <= 1100);
    }

    @Test
    public void testEstimateMaxFrozenMicroCents_PicksHighestBillableChannel() {
        CompletionRequest req = CompletionRequest.builder()
                .messages(Collections.singletonList(
                        Message.builder().role("user").content("hello quota billing").build()))
                .max_tokens(500)
                .build();

        ChannelDB cheapChannel = buildChannel("ch-cheap", (byte) 1,
                buildSimplePriceJson("1.00", "2.00"));
        ChannelDB expensiveTiered = buildChannel("ch-expensive", (byte) 1,
                buildTieredPriceJson("2.00", "4.00", "5.00", "10.00"));
        ChannelDB freeUltraExpensive = buildChannel("ch-free", (byte) 0,
                buildSimplePriceJson("999.00", "999.00"));
        ChannelDB brokenChannel = buildChannel("ch-broken", (byte) 1,
                "{invalid-json");

        long actual = estimator.estimateMaxFrozenMicroCents(
                req, "gpt-4o",
                Arrays.asList(cheapChannel, expensiveTiered, freeUltraExpensive, brokenChannel));

        CompletionPriceInfo highPriceInfo = JacksonUtils.deserialize(
                expensiveTiered.getPriceInfo(), CompletionPriceInfo.class);
        int inputTokens = estimator.estimateInputTokens(req);
        int outputTokens = estimator.resolveMaxOutputTokens(req, "gpt-4o");
        BigDecimal expectedCents = estimator.estimateChannelCostCents(highPriceInfo, inputTokens, outputTokens);
        long expectedMicroCents = QuotaAmountConverter.centsToMicroCentsForFreeze(expectedCents);

        assertTrue("Expected positive frozen amount, got: " + actual, actual > 0L);
        assertEquals(expectedMicroCents, actual);
        assertEquals(expectedMicroCents, estimator.estimateMaxFrozenMicroCents(
                req, "gpt-4o",
                Arrays.asList(cheapChannel, expensiveTiered, freeUltraExpensive, brokenChannel),
                inputTokens));
    }

    @Test
    public void testHasDeliveredOutputAndEstimateOutputTokens_TextReasoningAndToolCalls() {
        assertFalse(estimator.hasDeliveredOutput(null));
        assertFalse(estimator.hasDeliveredOutput(Collections.emptyList()));
        assertEquals(0, estimator.estimateOutputTokens(Collections.emptyList()));

        CompletionResponse.Choice emptyChoice = CompletionResponse.Choice.builder()
                .index(0)
                .message(Message.builder().role("assistant").content("").build())
                .build();
        assertFalse(estimator.hasDeliveredOutput(Collections.singletonList(emptyChoice)));
        assertEquals(0, estimator.estimateOutputTokens(Collections.singletonList(emptyChoice)));

        CompletionResponse.Choice textChoice = CompletionResponse.assistantMessageChoice(null, "Bella gateway streaming");
        assertTrue(estimator.hasDeliveredOutput(Collections.singletonList(textChoice)));
        // "Bella gateway streaming" = 23 UTF-8 bytes -> (23 + 1) / 2 = 12 tokens
        assertEquals(12, estimator.estimateOutputTokens(Collections.singletonList(textChoice)));

        CompletionResponse.Choice reasoningChoice = CompletionResponse.assistantMessageChoice("深度思考中", null);
        assertTrue(estimator.hasDeliveredOutput(Collections.singletonList(reasoningChoice)));
        // 5 个中文字符 = 15 UTF-8 bytes -> (15 + 1) / 2 = 8 tokens
        assertEquals(8, estimator.estimateOutputTokens(Collections.singletonList(reasoningChoice)));

        Message.ToolCall toolCall = Message.ToolCall.builder()
                .id("call_1")
                .type("function")
                .function(Message.FunctionCall.builder().name("get_weather").arguments("{\"city\":\"Beijing\"}").build())
                .build();
        CompletionResponse.Choice toolChoice = CompletionResponse.toolcallChoice(null, Collections.singletonList(toolCall));
        assertTrue(estimator.hasDeliveredOutput(Collections.singletonList(toolChoice)));
        assertTrue(estimator.estimateOutputTokens(Collections.singletonList(toolChoice)) > 0);
    }

    private static String buildSimplePriceJson(String inputPrice, String outputPrice) {
        return "{\"unit\":\"分/千token\",\"batchDiscount\":1.0,\"supplierDiscount\":1.0,\"tiers\":["
                + "{\"inputRangePrice\":{\"minToken\":0,\"maxToken\":2147483647,"
                + "\"input\":" + inputPrice + ",\"output\":" + outputPrice + "}}]}";
    }

    private static String buildTieredPriceJson(String lowIn, String lowOut, String highIn, String highOut) {
        return "{\"unit\":\"分/千token\",\"batchDiscount\":1.0,\"supplierDiscount\":1.0,\"tiers\":["
                + "{\"inputRangePrice\":{\"minToken\":0,\"maxToken\":1000,"
                + "\"input\":" + lowIn + ",\"output\":" + lowOut + "}},"
                + "{\"inputRangePrice\":{\"minToken\":1000,\"maxToken\":2147483647,"
                + "\"input\":" + highIn + ",\"output\":" + highOut + "}}]}";
    }

    private static ChannelDB buildChannel(String channelCode, Byte billingEnabled, String priceInfo) {
        ChannelDB channel = new ChannelDB();
        channel.setChannelCode(channelCode);
        channel.setBillingEnabled(billingEnabled);
        channel.setPriceInfo(priceInfo);
        return channel;
    }

    private static String buildBase64Image(int approxBytes) {
        StringBuilder sb = new StringBuilder(approxBytes + 32);
        sb.append("data:image/png;base64,");
        String chunk = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk";
        while (sb.length() < approxBytes) {
            sb.append(chunk);
        }
        return sb.toString();
    }
}
