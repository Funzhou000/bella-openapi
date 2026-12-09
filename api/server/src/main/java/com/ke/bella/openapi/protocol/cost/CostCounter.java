package com.ke.bella.openapi.protocol.cost;

import java.math.BigDecimal;
import java.sql.DataTruncation;
import java.sql.SQLDataException;
import java.sql.SQLException;
import java.sql.SQLIntegrityConstraintViolationException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.scheduling.annotation.Scheduled;

import com.ke.bella.openapi.utils.DateTimeUtils;

@Slf4j
public class CostCounter {
    static final int DEFAULT_MAX_CONSECUTIVE_FAILURES = 3;

    private final CostRecorder costRecorder;
    private final int maxConsecutiveFailures;
    private final ConcurrentHashMap<String, BigDecimal> costCache = new ConcurrentHashMap<>();

    public CostCounter(CostRecorder costRecorder) {
        this(costRecorder, DEFAULT_MAX_CONSECUTIVE_FAILURES);
    }

    public CostCounter(CostRecorder costRecorder, int maxConsecutiveFailures) {
        this.costRecorder = Objects.requireNonNull(costRecorder, "costRecorder must not be null");
        if(maxConsecutiveFailures <= 0) {
            throw new IllegalArgumentException("maxConsecutiveFailures must be positive");
        }
        this.maxConsecutiveFailures = maxConsecutiveFailures;
    }

    public void delta(String apikey, BigDecimal cost) {
        if(StringUtils.isBlank(apikey) || cost == null) {
            return;
        }
        int sign = cost.compareTo(BigDecimal.ZERO);
        if(sign <= 0) {
            if(sign < 0) {
                log.warn("Ignoring negative cost for apikey={}, cost={}", apikey, cost);
            }
            return;
        }
        costCache.merge(apikey, cost, BigDecimal::add);
    }

    @Scheduled(fixedRate = 60000)
    public synchronized void flush() {
        if(costCache.isEmpty()) {
            return;
        }
        List<String> keys = new ArrayList<>(costCache.keySet());
        String month = DateTimeUtils.getCurrentMonth();
        int consecutiveFailures = 0;
        for(String apikey : keys) {
            BigDecimal cost = costCache.remove(apikey);
            if(cost == null || cost.compareTo(BigDecimal.ZERO) <= 0) {
                continue;
            }
            try {
                costRecorder.recordCost(apikey, month, cost);
                consecutiveFailures = 0;
            } catch (Exception e) {
                if(isNonTransientDataException(e)) {
                    log.error("Dropping non-transient invalid cost entry for apikey={}, month={}, cost={}", apikey, month, cost, e);
                    continue;
                }
                costCache.merge(apikey, cost, BigDecimal::add);
                consecutiveFailures++;
                log.error("Failed to record cost for apikey={}, month={}, cost={} (consecutiveFailures={})",
                        apikey, month, cost, consecutiveFailures, e);
                if(consecutiveFailures >= maxConsecutiveFailures) {
                    log.warn("Aborting remaining cost flush after {} consecutive failures; remaining keys stay buffered for next flush",
                            consecutiveFailures);
                    break;
                }
            }
        }
    }

    static boolean isNonTransientDataException(Throwable throwable) {
        Throwable current = throwable;
        int depth = 0;
        while(current != null && depth < 16) {
            if(current instanceof DataIntegrityViolationException
                    || current instanceof DataTruncation
                    || current instanceof SQLDataException
                    || current instanceof SQLIntegrityConstraintViolationException
                    || current instanceof IllegalArgumentException) {
                return true;
            }
            if(current instanceof SQLException) {
                String sqlState = ((SQLException) current).getSQLState();
                if(sqlState != null && (sqlState.startsWith("22") || sqlState.startsWith("23"))) {
                    return true;
                }
            }
            if(current.getCause() == current) {
                break;
            }
            current = current.getCause();
            depth++;
        }
        return false;
    }

    public interface CostRecorder {
        void recordCost(String apikey, String month, BigDecimal cost);
    }
}
