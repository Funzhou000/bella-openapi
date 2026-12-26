package com.ke.bella.openapi.billing.quota;

import com.ke.bella.openapi.protocol.completion.CompletionPriceInfo;
import com.ke.bella.openapi.protocol.completion.CompletionRequest;
import com.ke.bella.openapi.protocol.completion.CompletionResponse;
import com.ke.bella.openapi.protocol.completion.Message;
import com.ke.bella.openapi.tables.pojos.ChannelDB;
import com.ke.bella.openapi.utils.JacksonUtils;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.List;
import java.util.Map;

/**
 * Chat 请求预冻结额度估算器（V1）。
 * <p>
 * 设计要点（对齐 RFC-001 4.1）：
 * <ul>
 *     <li>纯文本采用轻量 UTF-8 字节粗估（(bytes + 1) / 2），避免热路径跑 jtokkit 分词吃 CPU；</li>
 *     <li>多模态图片/音频绝不按 Base64 字节数计算，改为按固定常量 Token 估算防误冻；</li>
 *     <li>输出封顶优先级：extra_body.max_completion_tokens &gt; max_tokens &gt; 模型默认 &gt; 全局默认(4096)，n &gt; 1 时乘 n；</li>
 *     <li>多渠道 429 切换策略：循环前扫描全部候选渠道，按最高有效计费单价一次性预冻结；</li>
 *     <li>脏 priceInfo 或匹配异常打 WARN 跳过，避免单条脏配置阻断推理。</li>
 * </ul>
 */
@Slf4j
@Component
public class QuotaEstimator {

    private static final String EXTRA_MAX_COMPLETION_TOKENS = "max_completion_tokens";

    private final QuotaBillingProperties properties;

    public QuotaEstimator(QuotaBillingProperties properties) {
        if(properties == null) {
            throw new IllegalArgumentException("properties must not be null");
        }
        this.properties = properties;
    }

    /**
     * 估算请求输入 Token 数（纯文本 UTF-8 字节折算 + 工具定义 + 多模态媒体固定 Token）。
     */
    public int estimateInputTokens(CompletionRequest request) {
        if(request == null) {
            return 0;
        }
        long textUtf8Bytes = estimateToolsUtf8Bytes(request);
        long fixedMediaTokens = 0L;
        int imageFixedTokens = Math.max(0, properties.getImageFixedTokens());

        List<Message> messages = request.getMessages();
        if(CollectionUtils.isNotEmpty(messages)) {
            for (Message message : messages) {
                if(message == null) {
                    continue;
                }
                textUtf8Bytes += estimateMessageMetaUtf8Bytes(message);

                Object content = message.getContent();
                if(content == null) {
                    continue;
                }
                if(content instanceof String) {
                    String text = (String) content;
                    if(isDataUriMedia(text)) {
                        fixedMediaTokens += imageFixedTokens;
                    } else {
                        textUtf8Bytes += utf8Length(text);
                    }
                } else if(content instanceof Collection<?>) {
                    for (Object part : (Collection<?>) content) {
                        if(part == null) {
                            continue;
                        }
                        if(part instanceof String) {
                            String text = (String) part;
                            if(isDataUriMedia(text)) {
                                fixedMediaTokens += imageFixedTokens;
                            } else {
                                textUtf8Bytes += utf8Length(text);
                            }
                        } else if(part instanceof Map<?, ?>) {
                            Map<?, ?> partMap = (Map<?, ?>) part;
                            Object typeObj = partMap.get("type");
                            String type = (typeObj instanceof String) ? ((String) typeObj).trim() : null;

                            if(isMediaContentPart(type, partMap)) {
                                // 绝不读取 image_url / Base64 字节，统一按固定 Token 计入
                                fixedMediaTokens += imageFixedTokens;
                            } else if("text".equals(type) || partMap.containsKey("text")) {
                                Object textObj = partMap.get("text");
                                if(textObj instanceof String) {
                                    String text = (String) textObj;
                                    if(isDataUriMedia(text)) {
                                        fixedMediaTokens += imageFixedTokens;
                                    } else {
                                        textUtf8Bytes += utf8Length(text);
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        long totalTokens = (long) bytesToTokens(textUtf8Bytes) + fixedMediaTokens;
        return (int) Math.min(totalTokens, Integer.MAX_VALUE);
    }

    private static boolean isMediaContentPart(String type, Map<?, ?> part) {
        if("image_url".equals(type)
                || "input_image".equals(type)
                || "input_audio".equals(type)
                || "audio_url".equals(type)) {
            return true;
        }
        return part.containsKey("image_url") || part.containsKey("input_audio");
    }

    /**
     * 扫描候选渠道列表，按最高有效计费单价计算本次请求的最大预冻结金额（单位：微厘，CEILING）。
     * <p>
     * 不可计费、priceInfo 无效或算费异常的渠道会打 WARN 并跳过，避免单条脏配置阻断推理；
     * 若全部候选渠道被跳过则返回 0L。
     */
    public long estimateMaxFrozenMicroCents(CompletionRequest request, String model, List<ChannelDB> channels) {
        if(request == null || CollectionUtils.isEmpty(channels)) {
            return 0L;
        }
        return estimateMaxFrozenMicroCents(request, model, channels, estimateInputTokens(request));
    }

    /**
     * 使用已预计算的输入 Token 估算候选渠道最高预冻结金额（单位：微厘，CEILING），避免热路径重复扫描消息体。
     */
    public long estimateMaxFrozenMicroCents(CompletionRequest request, String model, List<ChannelDB> channels, int precomputedInputTokens) {
        if(request == null || CollectionUtils.isEmpty(channels)) {
            return 0L;
        }
        int inputTokens = Math.max(0, precomputedInputTokens);
        int maxOutputTokens = resolveMaxOutputTokens(request, model);
        long maxFrozenMicroCents = 0L;

        for (ChannelDB channel : channels) {
            if(!isBillableChannel(channel)) {
                continue;
            }
            CompletionPriceInfo priceInfo = parseCompletionPriceInfo(channel);
            if(priceInfo == null) {
                continue;
            }
            try {
                BigDecimal cents = estimateChannelCostCents(priceInfo, inputTokens, maxOutputTokens);
                long frozenMicroCents = QuotaAmountConverter.centsToMicroCentsForFreeze(cents);
                if(frozenMicroCents > maxFrozenMicroCents) {
                    maxFrozenMicroCents = frozenMicroCents;
                }
            } catch (RuntimeException e) {
                log.warn("Skip quota estimation due to calculation error: channelCode={}",
                        channel.getChannelCode(), e);
            }
        }
        return maxFrozenMicroCents;
    }

    /**
     * 判断流式/非流式 choices 中是否已包含向客户端下发的有效模型输出（content / reasoning_content / tool_calls / function_call）。
     */
    public boolean hasDeliveredOutput(List<CompletionResponse.Choice> choices) {
        if(CollectionUtils.isEmpty(choices)) {
            return false;
        }
        for (CompletionResponse.Choice choice : choices) {
            if(choice == null || choice.getMessage() == null) {
                continue;
            }
            Message message = choice.getMessage();
            if(hasNonEmptyContent(message.getContent())
                    || StringUtils.isNotEmpty(message.getReasoning_content())
                    || CollectionUtils.isNotEmpty(message.getTool_calls())
                    || message.getFunction_call() != null) {
                return true;
            }
        }
        return false;
    }

    /**
     * 基于 UTF-8 字节数轻量粗估已下发 choices 的输出 Token 数（用于 RFC 6.2 SSE 中途断流兜底计费）。
     */
    public int estimateOutputTokens(List<CompletionResponse.Choice> choices) {
        if(CollectionUtils.isEmpty(choices)) {
            return 0;
        }
        long utf8Bytes = 0L;
        for (CompletionResponse.Choice choice : choices) {
            if(choice == null || choice.getMessage() == null) {
                continue;
            }
            Message message = choice.getMessage();
            Object content = message.getContent();
            if(content instanceof String) {
                utf8Bytes += utf8Length((String) content);
            } else if(content != null) {
                utf8Bytes += JacksonUtils.toByte(content).length;
            }
            utf8Bytes += utf8Length(message.getReasoning_content());
            if(CollectionUtils.isNotEmpty(message.getTool_calls())) {
                utf8Bytes += JacksonUtils.toByte(message.getTool_calls()).length;
            }
            if(message.getFunction_call() != null) {
                utf8Bytes += JacksonUtils.toByte(message.getFunction_call()).length;
            }
        }
        return bytesToTokens(utf8Bytes);
    }

    private static boolean hasNonEmptyContent(Object content) {
        if(content == null) {
            return false;
        }
        if(content instanceof String) {
            return StringUtils.isNotEmpty((String) content);
        }
        if(content instanceof Collection<?>) {
            return !((Collection<?>) content).isEmpty();
        }
        return true;
    }

    /**
     * 解析输出 Token 封顶：extra_body.max_completion_tokens &gt; max_tokens &gt; 模型默认 &gt; 全局默认(4096)。
     * 当请求指定 n &gt; 1 时，总输出封顶乘以 n（安全截断于 Integer.MAX_VALUE）。
     */
    public int resolveMaxOutputTokens(CompletionRequest request, String model) {
        Integer maxOutput = null;
        if(request != null) {
            Map<String, Object> extraBody = request.getExtra_body();
            if(extraBody != null && extraBody.containsKey(EXTRA_MAX_COMPLETION_TOKENS)) {
                maxOutput = extractPositiveInteger(extraBody.get(EXTRA_MAX_COMPLETION_TOKENS));
            }
            if(maxOutput == null && request.getMax_tokens() != null && request.getMax_tokens() > 0) {
                maxOutput = request.getMax_tokens();
            }
        }
        int singleChoiceTokens = maxOutput != null ? maxOutput : properties.resolveDefaultMaxOutputTokens(model);
        int n = (request != null && request.getN() != null && request.getN() > 1) ? request.getN() : 1;
        long total = (long) singleChoiceTokens * n;
        return (int) Math.min(total, Integer.MAX_VALUE);
    }

    /**
     * 根据 CompletionPriceInfo 梯度单价（分/千token）计算预估费用（分），全程使用精确 BigDecimal。
     */
    public BigDecimal estimateChannelCostCents(CompletionPriceInfo priceInfo, int inputTokens, int outputTokens) {
        if(priceInfo == null) {
            throw new IllegalArgumentException("priceInfo must not be null");
        }
        if(inputTokens < 0 || outputTokens < 0) {
            throw new IllegalArgumentException(
                    "token counts must be non-negative, got input=" + inputTokens + ", output=" + outputTokens);
        }
        CompletionPriceInfo.RangePrice range = priceInfo.matchRangePrice(inputTokens, outputTokens);
        BigDecimal promptCost = range.getInput().multiply(BigDecimal.valueOf(inputTokens)).movePointLeft(3);
        BigDecimal outputCost = range.getOutput().multiply(BigDecimal.valueOf(outputTokens)).movePointLeft(3);
        return promptCost.add(outputCost);
    }

    protected boolean isBillableChannel(ChannelDB channel) {
        if(channel == null) {
            return false;
        }
        Byte billingEnabled = channel.getBillingEnabled();
        return billingEnabled == null || billingEnabled != 0;
    }

    protected CompletionPriceInfo parseCompletionPriceInfo(ChannelDB channel) {
        if(channel == null || StringUtils.isBlank(channel.getPriceInfo())) {
            log.warn("Skip quota estimation for channel with blank priceInfo: channelCode={}",
                    channel == null ? "null" : channel.getChannelCode());
            return null;
        }
        CompletionPriceInfo priceInfo = JacksonUtils.deserialize(channel.getPriceInfo(), CompletionPriceInfo.class);
        if(priceInfo == null || !priceInfo.validate()) {
            log.warn("Skip quota estimation for channel with invalid CompletionPriceInfo: channelCode={}",
                    channel.getChannelCode());
            return null;
        }
        return priceInfo;
    }

    protected long estimateToolsUtf8Bytes(CompletionRequest request) {
        if(request == null) {
            return 0L;
        }
        long bytes = 0L;
        if(CollectionUtils.isNotEmpty(request.getTools())) {
            bytes += JacksonUtils.toByte(request.getTools()).length;
        }
        if(CollectionUtils.isNotEmpty(request.getFunctions())) {
            bytes += JacksonUtils.toByte(request.getFunctions()).length;
        }
        return bytes;
    }

    protected long estimateMessageMetaUtf8Bytes(Message message) {
        if(message == null) {
            return 0L;
        }
        long bytes = 0L;
        bytes += utf8Length(message.getRole());
        bytes += utf8Length(message.getName());
        bytes += utf8Length(message.getReasoning_content());
        if(CollectionUtils.isNotEmpty(message.getTool_calls())) {
            bytes += JacksonUtils.toByte(message.getTool_calls()).length;
        }
        if(message.getFunction_call() != null) {
            bytes += JacksonUtils.toByte(message.getFunction_call()).length;
        }
        return bytes;
    }

    protected static long utf8Length(String text) {
        return StringUtils.isEmpty(text) ? 0L : text.getBytes(StandardCharsets.UTF_8).length;
    }

    protected static boolean isDataUriMedia(String text) {
        if(StringUtils.isEmpty(text)) {
            return false;
        }
        String trimmed = text.trim();
        return trimmed.startsWith("data:image/") || trimmed.startsWith("data:audio/");
    }

    protected static int bytesToTokens(long utf8Bytes) {
        if(utf8Bytes <= 0L) {
            return 0;
        }
        return (int) Math.min((utf8Bytes + 1L) / 2L, Integer.MAX_VALUE);
    }

    private static Integer extractPositiveInteger(Object raw) {
        if(raw == null) {
            return null;
        }
        if(raw instanceof Number) {
            long value = ((Number) raw).longValue();
            if(value > 0L) {
                return (int) Math.min(value, Integer.MAX_VALUE);
            }
            return null;
        }
        if(raw instanceof String) {
            String trimmed = ((String) raw).trim();
            if(StringUtils.isEmpty(trimmed)) {
                return null;
            }
            try {
                long value = Long.parseLong(trimmed);
                if(value > 0L) {
                    return (int) Math.min(value, Integer.MAX_VALUE);
                }
            } catch (NumberFormatException ignored) {
                return null;
            }
        }
        return null;
    }
}
