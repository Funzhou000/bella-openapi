package com.ke.bella.openapi.billing.quota;

/**
 * 配额账本基础设施或协议异常（供上层熔断器与降级策略区分业务拒单与系统故障）。
 */
public class QuotaLedgerException extends RuntimeException {

    public QuotaLedgerException(String message) {
        super(message);
    }

    public QuotaLedgerException(String message, Throwable cause) {
        super(message, cause);
    }
}
