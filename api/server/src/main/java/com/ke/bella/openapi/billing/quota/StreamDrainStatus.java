package com.ke.bella.openapi.billing.quota;

import org.redisson.api.StreamMessageId;

import lombok.Builder;
import lombok.Value;

/**
 * Redis Stream 消费组排空状态快照（用于 Redis 6.2 + Redisson 3.17.7 等价判定 {@code Pending == 0 && Lag == 0}）。
 */
@Value
@Builder
public class StreamDrainStatus {

    boolean drained;

    int pendingCount;

    int streamLength;

    StreamMessageId lastGeneratedId;

    StreamMessageId lastDeliveredId;

    String reason;

    public static StreamDrainStatus drainedEmpty() {
        return StreamDrainStatus.builder()
                .drained(true)
                .pendingCount(0)
                .streamLength(0)
                .reason("empty")
                .build();
    }

    public static StreamDrainStatus drained(int streamLength, StreamMessageId lastGen, StreamMessageId lastDel) {
        return StreamDrainStatus.builder()
                .drained(true)
                .pendingCount(0)
                .streamLength(streamLength)
                .lastGeneratedId(lastGen)
                .lastDeliveredId(lastDel)
                .reason("drained")
                .build();
    }

    public static StreamDrainStatus inFlight(int pendingCount, int streamLength,
            StreamMessageId lastGen, StreamMessageId lastDel, String reason) {
        return StreamDrainStatus.builder()
                .drained(false)
                .pendingCount(pendingCount)
                .streamLength(streamLength)
                .lastGeneratedId(lastGen)
                .lastDeliveredId(lastDel)
                .reason(reason)
                .build();
    }
}
