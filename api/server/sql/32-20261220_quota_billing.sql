SET NAMES utf8mb4;

-- 1. 请求级计费流水明细表（防双扣 + 对账唯一真相源）
CREATE TABLE IF NOT EXISTS `apikey_cost_ledger` (
    `id`              BIGINT         NOT NULL AUTO_INCREMENT COMMENT '主键ID',
    `request_id`      VARCHAR(64)    NOT NULL COMMENT '全局唯一请求ID（幂等防双扣核心键）',
    `ak_code`         VARCHAR(64)    NOT NULL DEFAULT '' COMMENT '发起请求的AK编码（子AK或独立AK）',
    `parent_ak_code`  VARCHAR(64)    NOT NULL DEFAULT '' COMMENT '父AK编码（无父AK则为空串）',
    `month`           VARCHAR(16)    NOT NULL DEFAULT '' COMMENT '归属账期月份 YYYY-MM（按冻结发起时刻）',
    `endpoint`        VARCHAR(64)    NOT NULL DEFAULT '' COMMENT '调用端点，如 /v1/chat/completions',
    `model`           VARCHAR(64)    NOT NULL DEFAULT '' COMMENT '实际路由模型名称',
    `channel_code`    VARCHAR(64)    NOT NULL DEFAULT '' COMMENT '实际命中渠道编码（排查单价差异）',
    `frozen_amount`   DECIMAL(16, 4) NOT NULL DEFAULT 0.0000 COMMENT '预冻结金额（分，无冻结入账为0）',
    `actual_amount`   DECIMAL(16, 4) NOT NULL DEFAULT 0.0000 COMMENT '实际结算金额（分，精确到微厘）',
    `billing_source`  VARCHAR(32)    NOT NULL DEFAULT 'UPSTREAM_USAGE' COMMENT '计费依据: UPSTREAM_USAGE / ESTIMATED_ON_ABORT / RECONCILE_BACKFILL',
    `status`          TINYINT        NOT NULL DEFAULT 1 COMMENT '入账类型: 1=NORMAL, 2=LATE_COMMIT, 3=RECONCILE_COMPENSATED, 4=DIRECT_NO_FREEZE, 5=ORPHAN_COMMIT',
    `ctime`           TIMESTAMP      NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    `mtime`           TIMESTAMP      NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
    PRIMARY KEY (`id`),
    UNIQUE KEY `uk_request_id` (`request_id`),
    KEY `idx_ak_month` (`ak_code`, `month`),
    KEY `idx_parent_month` (`parent_ak_code`, `month`),
    KEY `idx_ctime` (`ctime`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='AK请求级计费流水明细表';

-- 2. 事务发件箱表（Outbox Pattern）
CREATE TABLE IF NOT EXISTS `billing_outbox_event` (
    `id`            BIGINT       NOT NULL AUTO_INCREMENT COMMENT '主键ID',
    `event_id`      VARCHAR(64)  NOT NULL COMMENT '全局唯一事件ID（幂等防重复入箱）',
    `aggregate_id`  VARCHAR(64)  NOT NULL DEFAULT '' COMMENT '业务聚合键（如 request_id 或 akCode:month）',
    `event_type`    VARCHAR(32)  NOT NULL DEFAULT '' COMMENT '事件类型，如 QUOTA_THRESHOLD_ALERT / BILLING_SETTLED',
    `payload`       JSON         NOT NULL COMMENT '事件消息体JSON',
    `status`        TINYINT      NOT NULL DEFAULT 0 COMMENT '状态: 0=NEW, 1=SENT, 2=FAILED, 3=DEAD, 4=PROCESSING',
    `retry_count`   INT          NOT NULL DEFAULT 0 COMMENT '已重试次数',
    `next_retry_at` TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '下次允许扫描/重试时间（PROCESSING态兼作租约过期时间）',
    `last_error`    VARCHAR(512) NOT NULL DEFAULT '' COMMENT '最近一次投递失败原因',
    `ctime`         TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    `mtime`         TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
    PRIMARY KEY (`id`),
    UNIQUE KEY `uk_event_id` (`event_id`),
    KEY `idx_status_retry` (`status`, `next_retry_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='计费事务发件箱表';

-- 3. 对账与异常差异工单表
CREATE TABLE IF NOT EXISTS `quota_reconcile_diff` (
    `id`              BIGINT         NOT NULL AUTO_INCREMENT COMMENT '主键ID',
    `diff_key`        VARCHAR(128)   NOT NULL COMMENT '幂等工单键，如 2026-12-18:ak_xxx:REDIS_MYSQL_DIFF 或 ZOMBIE:req_xxx',
    `diff_type`       VARCHAR(32)    NOT NULL DEFAULT '' COMMENT '异常类型: ZOMBIE_TIMEOUT / LATE_COMMIT / ORPHAN_COMMIT / POISON_STREAM_MSG / LEDGER_SUMMARY_DIFF / REDIS_MYSQL_DIFF / MISSING_BILLING / AMOUNT_MISMATCH',
    `ak_code`         VARCHAR(64)    NOT NULL DEFAULT '' COMMENT '涉及AK编码',
    `month`           VARCHAR(16)    NOT NULL DEFAULT '' COMMENT '涉及账期月份 YYYY-MM',
    `request_id`      VARCHAR(64)    NOT NULL DEFAULT '' COMMENT '关联请求ID（月度汇总类差异可为空串）',
    `expected_amount` DECIMAL(16, 4) NOT NULL DEFAULT 0.0000 COMMENT '基准期望金额（分，通常为MySQL真相源）',
    `actual_amount`   DECIMAL(16, 4) NOT NULL DEFAULT 0.0000 COMMENT '对比侧实际金额（分，如Redis或日志侧）',
    `diff_amount`     DECIMAL(16, 4) NOT NULL DEFAULT 0.0000 COMMENT '差额 = expected_amount - actual_amount（分）',
    `status`          TINYINT        NOT NULL DEFAULT 0 COMMENT '处理状态: 0=OPEN, 1=AUTO_FIXED, 2=RESOLVED',
    `detail`          VARCHAR(512)   NOT NULL DEFAULT '' COMMENT '差异上下文或修复说明',
    `ctime`           TIMESTAMP      NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    `mtime`           TIMESTAMP      NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
    PRIMARY KEY (`id`),
    UNIQUE KEY `uk_diff_key` (`diff_key`),
    KEY `idx_status_ctime` (`status`, `ctime`),
    KEY `idx_ak_month` (`ak_code`, `month`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='配额对账与异常差异工单表';
