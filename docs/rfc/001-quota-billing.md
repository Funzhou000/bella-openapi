# RFC-001: Route A — V1 配额防超扣与计费一致性方案

- **Author**: Funzhou000
- **Version**: V1.1（基于 RFC V1 评审意见修订，已闭环全部 P0/P1 项）
- **Status**: Ready for Review
- **Target Repo**: `bella-openapi` (`api/server`)

## 1. Background & Problem Statement

当前 `bella-openapi` 计费与月配额链路存在 3 个一致性缺陷：

1. **并发超扣**：`MonthQuotaInterceptor.java` 读的是 60s 异步刷盘后的旧余额，且用 `double` 除 100 比较，高并发/长流式请求瞬间打穿月额度。
2. **硬宕机丢账 & 重放双扣**：`CostLogHandler.java` 把费用打进 `CostCounter.java` 的纯内存 `ConcurrentHashMap`，每 60s `flush()` 一次，`kill -9`/OOM 必丢未刷盘数据；异常重放又缺乏请求级幂等。
3. **多实例缓存倒挂**：`ApikeyService.java` 的 `recordCost()` 先 DB 累加再 `queryCost` 返回，由 `@CacheUpdate` 写回 Redis；实例 A（读到 110）若晚于实例 B（读到 130）写缓存，旧值直接覆盖新值：
   - **T1**：实例 A 提交 DB 事务（`amount = 110`），`queryCost()` 返回 `#result = 110`，但在执行 `@CacheUpdate` 写 Redis 前发生短暂调度延迟 / GC 停顿；
   - **T2**：实例 B 提交 DB 事务（基于 `110` 累加为 `130`），`queryCost()` 返回 `#result = 130`；
   - **T3**：实例 B 先完成 `@CacheUpdate`，将 Redis 余额写入 **`130`**；
   - **T4**：实例 A 恢复执行 `@CacheUpdate`，将旧值 **`110`** 覆盖写入 Redis，造成**旧值覆盖新值**（缓存少记 20 分，高并发下放大超扣窗口）。

## 2. Goals & Non-Goals

### 2.1 Goals (V1)

- **接口覆盖与账本统一**：V1 优先对高频主链路 `/v1/chat/completions`（非流式 + SSE 流式）落地完整「预冻结 → 结算/释放」闭环；对已灰度至 `ENFORCE` 的 `rootAkCode`，其余非 Chat 端点通过统一的无冻结原子入账（`DIRECT_COMMIT`）共用同一套 Redis 账本与 MySQL 流水表，确保单个 AK 家族永远只有一本账。
- **并发防超扣**：通过 Redis + Lua 原子预冻结与父子 AK 联合校验，将并发及长流式场景下的超扣风险从“数倍打穿”收敛至**仅允许单次请求估算尾差**（`actual > frozen` 时补记实账，不产生并发击穿）。
- **硬宕机零丢账 & 重放零双扣**：淘汰 `CostCounter` 60s 纯内存聚合，将 **JVM 进程级 `kill -9`/OOM 导致的丢账窗口从 60s 降至 0**（Redis 自身宕机受限于 AOF `everysec` 最多约 1s，由对账兜底）；通过「Redis 请求状态机 + MySQL 唯一索引」双层幂等防线，保证异常重试/消息重放 **0 双扣**。
- **消除缓存倒挂 & 严控热路径延迟**：用 Redis `HINCRBY` 增量原子变更替代 `@CacheUpdate` 绝对值写回，彻底根治多实例乱序覆盖；热路径 `FREEZE` Lua 执行 P99 耗时控制在 **< 2ms**。

### 2.2 Non-Goals (V1)

- **不做流式动态分段续冻**：V1 用“单次参数封顶预冻结”，避免流式中途续冻失败强断 SSE 带来的状态撕裂（V2 按需演进）。
- **V1 不对非 Chat 端点（Realtime WebSocket / Audio / Images / Video 等）做前置预冻结**：先以 `ChatController` 为标杆跑通冻结闭环，非 Chat 端点在 V1 仅统一后置记账出口（`DIRECT_COMMIT`），后续按端点逐步补齐预冻结。
- **不做跨月零点毫秒级账期拆账**：跨月瞬间仍在进行的请求，统一归属到**冻结发起时刻的账期月份 `YYYY-MM`**，避免跨两个月 Key 结算。
- **V1 不做上游厂商账单自动追扣/冲正**：日终对账先保证平台内部 `Redis ↔ MySQL ↔ 网关日志` 三账合一，差异输出告警报表人工介入。

## 3. Architecture Overview & Integration Points

### 3.1 新链路切入点与新旧隔离

- **入口粗筛（保留）**：`MonthQuotaInterceptor` 承担额度早就打满的 AK 快速拦截，在进 Controller 反序列化大 JSON、路由、安全审核之前直接 429 挡掉，节省 CPU。
- **精准预冻结（新增）**：下沉到 `ChatController`，在 `router.routeCandidates(...)` 拿到候选渠道列表之后、进入 `for (ChannelDB channel : channels)` 循环之前，按候选渠道最高单价一次性预冻结，并在 `EndpointProcessData` 中打标 `quotaFrozen = true`。
- **多渠道 429 上游故障切换**：采用**循环外按最高价只冻一次**策略——429 切渠道期间**不触发 `CANCEL`**，继续持有同一笔冻结；只有当**整个 `for` 循环所有渠道都失败**（`ChatController` 第 185–189 行抛异常退出）时，才触发一次 `CANCEL`。
- **统一结算出口（改造 `EndpointLogger.log()` 同步段）**：
  - **触发时机**：无论非流式（`EndpointResponseAdvice.beforeBodyWrite()`）还是 SSE 流式（`StreamCompletionCallback.finish()`），最终都会汇流至 `EndpointLogger.log()`。在紧跟 `handler.process(log)` 补齐 `usage` 之后、发布 Disruptor 之前，由统一的 `QuotaSettlementService` 同步算费（将 `cost` 与 `costDetails` 填回 `EndpointProcessData`）并执行 Redis Lua 结算（耗时 < 1ms）。
  - **防止新旧双扣（关键隔离）**：新链路结算完成后，在 `EndpointProcessData` 上设置独立标记 **`quotaSettled = true`**（不复用语义不同的 `billingSkipped`）。下游 `CostLogHandler` 收到事件时若检测到 `quotaSettled == true`，**直接 `return`**（跳过重复算费与 `costCounter.delta()`）；由于 `cost` / `costDetails` 已在同步段填好，后续 `PrometheusLogHandler` 与 `LogRecordHandler` 照常无损工作。
  - **全端点分流全景（消除账本割裂）**：
    - `rootAkCode` 为 **`OFF`** 模式：全端点沿用老链路 `CostLogHandler` → `CostCounter`（兜底回滚）；
    - `rootAkCode` 为 **`ENFORCE`** 模式：`/v1/chat/completions` 走 `FREEZE → COMMIT/CANCEL`；其余非 Chat 端点跳过 `FREEZE`，在结算出口走 **`DIRECT_COMMIT`**（不减 `frozen`，直接原子累加同一个 Redis `used` + `XADD` 入同一个 Stream + 落同一张 `apikey_cost_ledger` 与 `apikey_month_cost`），同样打标 `quotaSettled = true`。

### 3.2 异常路径与 `COMMIT / CANCEL` 判定规则

不能只依赖 `try/catch` 触发 `CANCEL`：在 `ChatController` 中仅对 `429` 抛出重试异常，若上游返回 HTTP 400/500/503 并封装在 `CompletionResponse.error` 中，Controller 会正常 `return response` 不进 `catch`，随后同样进入 `EndpointResponseAdvice` → `EndpointLogger.log()`。因此统一结算入口按以下规则判定：

| 终止场景 | 典型触发路径 | 结算动作 | 说明 |
| :--- | :--- | :--- | :--- |
| **未调用上游 / 上游报错无有效计费** | 请求前入参或安全风控拦截、建连/读超时、5xx 异常、全渠道 429 耗尽、或 `response == null \|\| response.getError() != null` 且无有效 `usage` | **`CANCEL`** | 全额释放冻结额，`used` 不变 |
| **上游已成功推理并返回 `usage`** | 正常非流式/SSE 结束；或响应后安全审核 `safetyCheck(response)` 拦截（上游已实际推理扣费） | **`COMMIT`**（`UPSTREAM_USAGE`） | 按 `response.usage` 精确结算，多退少补 |
| **SSE 流式已吐出内容后中途断流（无 `usage`）** | 客户端主动断连或上游 mid-stream TCP 断流，未收到末包 `usage`，但 `choiceBuffer` 已有下发内容 | **`COMMIT`**（`ESTIMATED_ON_ABORT`） | 基于输入预估 + `choiceBuffer` 已吐文本本地粗估后结算（详见 6.2） |

### 3.3 主链路时序图

```mermaid
sequenceDiagram
    autonumber
    participant Client
    participant Interceptor as MonthQuotaInterceptor
    participant Controller as ChatController
    participant Redis as Redis (Lua + Stream)
    participant Upstream as 上游 LLM
    participant Logger as EndpointLogger / Settlement
    participant Disruptor as CostLogHandler -> LogRepo

    Client->>Interceptor: POST /v1/chat/completions
    Interceptor->>Redis: 读 bal(used + frozen) 粗筛
    alt 额度已打满
        Interceptor-->>Client: 429 RateLimitException (Fail-Fast)
    end
    Interceptor->>Controller: 放行并解析请求体、路由 channels
    Controller->>Redis: Lua FREEZE (父子AK联合校验 + ZADD过期索引)
    alt 额度不足
        Controller-->>Client: 429 拒绝请求
    end
    Controller->>Upstream: 转发请求（429 切渠道期间保持同一冻结）
    Upstream-->>Controller: 返回响应 / SSE 流 / 异常
    Controller->>Logger: 汇流至 EndpointLogger.log()
    Logger->>Logger: 算费填回 cost/costDetails + 判定 COMMIT / CANCEL
    Logger->>Redis: 同步执行 Lua COMMIT(+ZREM+XADD) 或 CANCEL(+ZREM)
    Logger->>Disruptor: 标 quotaSettled=true 后发布 LogEvent
    Note over Disruptor: CostLogHandler 见 quotaSettled=true 跳过 CostCounter<br/>PrometheusLogHandler / LogRecordHandler 照常落盘
```

## 4. Core Design: Estimation, State Machine & Redis Lua

### 4.1 金额单位统一与预冻结估算模型

> [!IMPORTANT] 全链路金额单位拍板（收口至唯一 `QuotaAmountConverter`）
> - **统一换算基准**：$1\text{ 元} = 100\text{ 分} = 1{,}000{,}000\text{ 微厘}$（$1\text{ 分} = 10{,}000\text{ 微厘}$）。
> - **Redis 全链路**：一律使用 64 位整数 `long`（单位：**微厘**），走 `HINCRBY` 杜绝浮点漂移；在 Lua 5.1 内部 $2^{53}-1$ 安全整数上限内可精确支持单月单 AK 高达 **90 亿元**。
> - **MySQL 全链路**：新老账单表统一使用 `DECIMAL(16, 4)` / 老表 `DECIMAL(12, 4)`（单位：**分**，4 位小数与微厘精确 1:1 无损映射），对账 SQL 零换算。
> - **舍入规范**：预冻结统一 `RoundingMode.CEILING`（向上取整，宁可多冻 1 微厘防超扣）；实际结算统一 `RoundingMode.HALF_UP`；通过 `BigDecimal.valueOf(microCents, 4)` 在消费者落库边界无损转分。

- **输入 Token 估算**：
  - **纯文本内容**：按 `utf8Bytes / 2` 轻量粗估（微秒级、不吃 CPU，避免热路径跑 `jtokkit` 分词）；
  - **多模态二进制块（如 `image_url` / Base64 图片）**：**不将 Base64 字节长度计入文本估算**（防止单张 2MB 图片被估出百万 Token 导致误冻），改为按固定常量比例估算（如每张图片按可配置常量 `1000 tokens` 计入输入预估）。
- **输出 Token 封顶**：
  - 请求传了 `max_tokens` / `max_completion_tokens`：直接采用该值；
  - 未传时：取配置文件中对应的模型默认封顶值（如 `4096`），支持动态调整。
- **429 多渠道重试冻结策略**：`channels` 列表在进入 `for` 循环前已由 `router.routeCandidates(...)` 全部获取，因此采用**循环前按最高价只冻一次**策略：
  - **在 `for` 循环开始前**：纯内存扫描 `channels`，取最高 `priceInfo` 计算 `maxFrozenAmt`，**循环外只执行 1 次 `FREEZE`**；
  - **循环内**：429 切渠道期间**不 `CANCEL` 也不重冻**；
  - **循环外异常兜底**：若 `safetyCheck` 失败或所有候选渠道全部失败退出循环，统一触发 1 次 `CANCEL`。

### 4.2 Redis Key Schema & HashTag 设计

所有参与单条 Lua 原子脚本的 Key **统一使用固定 64 分桶 HashTag `{q:N}`**，其中分桶号按根 AK 稳定计算：

```java
int shard = Math.floorMod(rootAkCode.hashCode(), 64); // 本地可配为 1 或 16 桶；避免 Math.abs(MIN_VALUE) 负数坑
```

- **生命周期约束**：`非流式 expireAt (5min) / 流式 expireAt (35min, 高于 30min SSE 超时) < req TTL (2h)`。

| Key 用途         | Key 命名模板（统一 `{q:N}`）                   | 数据结构          | 核心字段 / 内容                                                                                           | TTL 策略                                                 |
| :------------- | :------------------------------------- | :------------ | :-------------------------------------------------------------------------------------------------- | :----------------------------------------------------- |
| **AK 月账本**     | `quota:{q:N}:{yyyy-MM}:bal:{akCode}`    | `Hash`        | `used`, `frozen`（微厘整数）                                                                              | `40d`                                                  |
| **请求冻结凭证**     | `quota:{q:N}:{yyyy-MM}:req:{requestId}` | `Hash`        | `status`, `akCode`, `parentAk`, `frozenAmt`, `actualAmt`, `expireAt`, `billingSource`               | `2h`                                                   |
| **僵尸扫描索引**     | `quota:{q:N}:freeze:zset`              | `ZSet`        | `member`: `requestId\|akCode\|parentAkCode\|month`<br>`score`: `expireAtEpochMs`                    | 常驻无 TTL（正常结算时 `ZREM` 实时清理）                             |
| **结算落库队列**     | `quota:{q:N}:commit:stream`            | `Stream`      | `requestId`, `akCode`, `parentAk`, `month`, `frozenAmt`, `actualAmt`, `commitType`, `billingSource` | 不设 TTL；按消费组已 `XACK` 水位执行 `XTRIM MINID` + 大 `MAXLEN` 兜底 |
| **冷启动回源锁**     | `quota:lock:init:{akCode}:{yyyy-MM}`    | Redisson Lock | 防账本 Key 缺失时并发回源击穿 MySQL（不参与 Lua，不受 Slot 限制）                                                         | 锁租约 `5s`                                               |
| **Reaper 分片锁** | `quota:lock:reaper:{q:N}`              | Redisson Lock | 多实例 `tryLock(0)` 抢分片防重复扫描（不参与 Lua，不受 Slot 限制）                                                       | 锁租约 `30s`                                              |

- **Cluster HashTag 选型与热点定量评估**：
  - **为何统一为 `{q:N}` 而非 `{rootAk}`**：同一 `rootAkCode`（父 AK + 所有子 AK）必然命中同一个分桶 `N`，使账本、请求凭证、僵尸 ZSet 与结算 Stream **4 类 Key 100% 落入同一 Slot（零 `CROSSSLOT`）**；同时后台 Stream 消费者与僵尸 Reaper 仅需轮询固定 64 个分片，彻底避免遍历海量 `{rootAk}` Key。
  - **单分片 QPS 定量测算**：
    1. **放大系数**：每次 LLM 请求打 2 次 Lua（`FREEZE` + `COMMIT/CANCEL`），业务 QPS 为 $Q$ 时，对应分片承受 $2Q$ 次 Lua/s；
    2. **安全水位**：单核 Redis 执行短 Lua（耗时 ~50–100 μs）在保证 P99 < 2ms 且留足 CPU 余量下，安全上限约 1.5 万 ~ 3 万 Lua QPS → 折合单分片可稳定支撑 **7,500 ~ 15,000 业务 QPS**；
    3. **业务对照**：`bella-openapi` 全平台日均 1.5 亿调用，全站平均仅 ~1,700 QPS（高峰数千到上万），64 分片打散后单分片远低于安全水位，且上游 LLM 本身存在 RPM/TPM 限流，V1 同槽方案在性能上完全安全。
  - **风险防线与 V2 演进**：V1 通过监控单分片 CPU 与 `QpsRateLimitInterceptor` 前置兜底；若未来出现单一超级热点父 AK，V2 可平滑演进为**网关本地配额批零预分配（Token Bucket）**，将热父 AK 的 Redis 写频率降低 100 倍。
- **现有 Lua 基础设施复用**：
  - 复用现有 `LuaScriptManager` 的 SHA 缓存与 `ScriptType` 目录约定（新增 `quota("quota")`），仅对 `LuaScriptExecutor` 增加向后兼容的重载方法以支持 `RScript.ReturnType.MULTI`、`StringCodec.INSTANCE` 及 `NOSCRIPT` 自动重载重试，不破坏现有限流/指标脚本。

### 4.3 请求级状态机与 Lua 原子脚本逻辑

```mermaid
stateDiagram-v2
    [*] --> NONE
    NONE --> FROZEN: FREEZE (校验通过 + ZADD)
    NONE --> COMMITTED: DIRECT_COMMIT (非Chat无冻结) / ORPHAN_COMMIT (凭证丢失兜底)
    FROZEN --> COMMITTED: COMMIT (多退少补 + ZREM + XADD)
    FROZEN --> CANCELLED: CANCEL / CANCEL_ZOMBIE (释放冻结 + ZREM)
    CANCELLED --> COMMITTED: LATE_COMMIT (仅补记 used + XADD)
    COMMITTED --> COMMITTED: 重复 COMMIT / CANCEL (幂等返回)
```

以下为 4 段核心原子脚本骨架（核心原则：**先幂等、再冷启动检查、再全校验、最后统一原子写，父子双账本全成全败**）：

```text
// === 1. FREEZE(childBalKey, parentBalKey?, reqKey, zsetKey, frozenAmt, childQuota, parentQuota, expireAtMs, zsetMember, ttl=2h) ===
// 1. 幂等检查
if reqKey.status != null:
    return ALREADY_EXISTS

// 2. 冷启动存在性检查（子/父账本均须已初始化，禁止隐式当 0 累加）
if EXISTS(childBalKey) == 0 || (parentAk != null && EXISTS(parentBalKey) == 0):
    return NEED_INIT

// 3. 校验阶段（只读不写！任一不通过立即返回，零副作用）
if parentAk == null || childQuota > 0:                // 独立 AK，或配置了独立额度的子 AK
    if childBal.used + childBal.frozen + frozenAmt > childQuota:
        return REJECT_CHILD_QUOTA
if parentAk != null:                                  // 只要有父 AK，父总额度必校验
    if parentBal.used + parentBal.frozen + frozenAmt > parentQuota:
        return REJECT_PARENT_QUOTA

// 4. 写入阶段（全部通过，原子同时更新子/父账本 + 请求记录 + 过期索引）
childBal.frozen += frozenAmt                          // 即使 childQuota==0，子 AK 也记账便于统计
if parentAk != null:
    parentBal.frozen += frozenAmt
reqKey.hset(status="FROZEN", akCode, parentAk, frozenAmt, actualAmt=0, expireAt=expireAtMs)
reqKey.expire(ttl)
redis.call("ZADD", zsetKey, expireAtMs, zsetMember)
return OK
```

```text
// === 2. COMMIT(childBalKey, parentBalKey?, reqKey, zsetKey, streamKey, actualAmt, zsetMember, billingSource, isShadow) ===
if reqKey.status == COMMITTED:
    return OK                                         // 幂等返回，不重复改账本、不重复 XADD

if reqKey.status == FROZEN:
    childBal.frozen -= reqKey.frozenAmt
    childBal.used   += actualAmt
    if parentAk != null:
        parentBal.frozen -= reqKey.frozenAmt
        parentBal.used   += actualAmt
    reqKey.hset(status="COMMITTED", actualAmt=actualAmt, billingSource=billingSource)
    redis.call("ZREM", zsetKey, zsetMember)
    if !isShadow:
        redis.call("XADD", streamKey, "*", "requestId", requestId, "akCode", akCode,
                   "parentAk", parentAk, "month", month, "frozenAmt", reqKey.frozenAmt,
                   "actualAmt", actualAmt, "commitType", "NORMAL", "billingSource", billingSource)
    return OK

if reqKey.status == CANCELLED:                        // 僵尸回收先 Cancel，上游迟到 Commit
    childBal.used += actualAmt                        // frozen 早已释放，只补记实账
    if parentAk != null:
        parentBal.used += actualAmt
    reqKey.hset(status="COMMITTED", actualAmt=actualAmt, billingSource=billingSource)
    redis.call("ZREM", zsetKey, zsetMember)
    if !isShadow:
        redis.call("XADD", streamKey, "*", "requestId", requestId, "akCode", akCode,
                   "parentAk", parentAk, "month", month, "frozenAmt", reqKey.frozenAmt,
                   "actualAmt", actualAmt, "commitType", "LATE_COMMIT", "billingSource", billingSource)
    return LATE_COMMITTED

if reqKey.status == null:                             // 极端兜底：超 2h TTL 过期或 AOF 丢失（孤儿提交）
    // 绝不扣减 frozen（避免重复释放或减成负数），仅补记实账并回写终态防短时重试
    if EXISTS(childBalKey) == 0 || (parentAk != null && EXISTS(parentBalKey) == 0):
        return NEED_INIT
    childBal.used += actualAmt
    if parentAk != null:
        parentBal.used += actualAmt
    reqKey.hset(status="COMMITTED", akCode=akCode, parentAk=parentAk,
                frozenAmt=0, actualAmt=actualAmt, billingSource=billingSource)
    reqKey.expire(2h)
    redis.call("ZREM", zsetKey, zsetMember)
    if !isShadow:
        redis.call("XADD", streamKey, "*", "requestId", requestId, "akCode", akCode,
                   "parentAk", parentAk, "month", month, "frozenAmt", 0,
                   "actualAmt", actualAmt, "commitType", "ORPHAN_COMMIT", "billingSource", billingSource)
    return ORPHAN_COMMITTED                           // Java 侧记录 quota_reconcile_diff 并告警
```

```text
// === 3. CANCEL / CANCEL_ZOMBIE(childBalKey, parentBalKey?, reqKey, zsetKey, zsetMember, isZombie, nowMs) ===
if reqKey.status == CANCELLED || reqKey.status == COMMITTED || reqKey.status == null:
    redis.call("ZREM", zsetKey, zsetMember)           // 兜底清理残留索引，终态/缺失幂等返回
    return OK

if reqKey.status == FROZEN:
    if isZombie && nowMs < tonumber(reqKey.expireAt):
        return NOT_EXPIRED                            // 防止时钟/误扫提前释放未过期请求
    childBal.frozen -= reqKey.frozenAmt
    if parentAk != null:
        parentBal.frozen -= reqKey.frozenAmt
    reqKey.hset(status="CANCELLED")
    redis.call("ZREM", zsetKey, zsetMember)
    return OK
```

```text
// === 4. DIRECT_COMMIT(childBalKey, parentBalKey?, reqKey, streamKey, actualAmt, billingSource) ===
// 用于已切 ENFORCE 的 rootAkCode 下的非 Chat 端点（无前置 FREEZE，统一记账出口）
if reqKey.status == COMMITTED:
    return OK
if EXISTS(childBalKey) == 0 || (parentAk != null && EXISTS(parentBalKey) == 0):
    return NEED_INIT
childBal.used += actualAmt
if parentAk != null:
    parentBal.used += actualAmt
reqKey.hset(status="COMMITTED", akCode=akCode, parentAk=parentAk,
            frozenAmt=0, actualAmt=actualAmt, billingSource=billingSource)
reqKey.expire(2h)
redis.call("XADD", streamKey, "*", "requestId", requestId, "akCode", akCode,
           "parentAk", parentAk, "month", month, "frozenAmt", 0,
           "actualAmt", actualAmt, "commitType", "DIRECT_NO_FREEZE", "billingSource", billingSource)
return OK
```

- **关键边界处理**：
  1. **重复调用 `FREEZE` / `COMMIT` / `CANCEL`**：Lua 首先校验 `reqKey.status`，已存在或已达终态直接幂等返回，不重复增减账本。
  2. **`COMMIT` 时 `actual > frozen`（甚至超月额度）**：上游已实际消耗 Token，**必须无条件按 `actualAmt` 记实账**（允许 `used` 出现单次估算尾差级小幅超额，绝不拒绝结算导致丢账）。
  3. **僵尸扫描先 `CANCEL`、上游后到 `COMMIT`**：`COMMIT` 命中 `CANCELLED` 分支时不再扣减 `frozen`（已释放），仅补记 `used += actualAmt` 并迁至 `COMMITTED`。
  4. **孤儿提交（`reqKey.status == null`）**：绝不碰 `frozen`，直接补记 `used`、回写 `COMMITTED`（TTL 2h）并入 Stream（`ORPHAN_COMMIT`）；MySQL `uk_request_id` 兜底防重放，Java 侧同步记录 `quota_reconcile_diff` 告警。

## 5. Persistence, Durability & Idempotent Billing

### 5.1 端到端防丢账与防双扣链路（Redis Stream + MySQL 事务）

1. **完整时序（两棒接力）**：

```text
【第 1 棒：扛高并发、防网关 kill -9 丢账】
  网关请求线程 ──(1ms)──▶ Redis Lua COMMIT / DIRECT_COMMIT（"Redis 版 Outbox"）
                            ├─ 原子改账本状态（释放冻结 + 加已用 + ZREM）
                            └─ 原子 XADD 塞小票进 Redis Stream

【第 2 棒：落 MySQL 总账、可靠通知下游】
  后台会计线程 ──(微批捞票)──▶ MySQL 本地事务（"经典 MySQL Outbox"）
                                ├─ 1. INSERT IGNORE 流水表（唯一索引防双扣）
                                ├─ 2. TreeMap<(akCode,month)> 升序 UPSERT apikey_month_cost
                                └─ 3. INSERT billing_outbox_event 发件箱表
                              ──(事务提交后)──▶ XACK 撕掉 Redis Stream 小票

【第 2 棒兜底：PEL 孤儿消息接管】
  PEL 恢复定时任务 (每 15s) ──▶ XAUTOCLAIM (Redis 6.2+) / XPENDING+XCLAIM (6.0 兼容)
                            ──▶ 接管 idle > 30s 未 ACK 消息重走 MySQL 幂等落库
                            ──▶ deliveryCount >= 5 毒消息转存 quota_reconcile_diff 并 XACK

【第 2 棒后续：邮递员发件】
  Outbox 定时扫描线程 ──▶ 扫 billing_outbox_event (FOR UPDATE SKIP LOCKED)
                     ──▶ 通知下游组件（如：额度超 80%/100% 发告警、推财务对账/审计 Kafka）
```

2. **两道防双扣防线**：
   - **第一道（Redis 请求状态机）**：`COMMITTED / CANCELLED / FROZEN` 状态校验（详见 4.3），防**网关侧 `COMMIT` 超时重试**导致重复修改账本或重复 `XADD`。
   - **第二道（MySQL 唯一索引 `uk_request_id`）**：防**Stream 消费者提交 MySQL 事务后、未 `XACK` 前崩溃，被 PEL 接管任务重投引发的重复落库**；重复插入 `apikey_cost_ledger` 时因唯一键冲突返回 `affected_rows == 0`，跳过汇总累加并直接 `XACK`。
3. **AOF 丢账边界与 Stream PEL 恢复说明**：
   - **AOF 丢账边界**：网关 JVM 进程 `kill -9`/OOM 零丢账；仅当数据刚进入 Redis 尚未完成 AOF 刷盘（`appendfsync everysec` 窗口约 1s）且 Redis 本身断电时存在极小丢账窗口，由后续对账链路兜底。
   - **PEL 崩溃恢复**：Redis Stream 消费组的 `XREADGROUP ... >` 仅拉取新消息，不会自动重推已挂消费者名下的 Pending 消息；必须通过后台定时任务每 `15s` 扫描 64 个分片的 PEL，将 `idle > 30s` 的未确认消息强制过户给存活实例重试（兼容策略：Redis 6.2+ 用 `XAUTOCLAIM`，Redis 6.0 降级为 `XPENDING + XCLAIM`）。单条消息连续失败达 `5` 次（毒消息）则写入 `quota_reconcile_diff`（`POISON_STREAM_MSG`）、告警并 `XACK` 移出 PEL，防止卡死消费组。

### 5.2 数据库表结构设计（新增 3 张表完整 DDL）

#### 系统维护的 5 张表全景分工

| 表名 | 状态 | 一句话角色（餐厅类比） |
| :--- | :--- | :--- |
| `apikey` | **原有**（只读） | **会员卡档案**：存每个 AK 的 `code`、`parent_code`、`owner_type`、`month_quota`（元） |
| `apikey_month_cost` | **原有**（结构不变） | **月度总账本**：每个 `(ak_code, month)` 一行，存本月累计花费（`DECIMAL(12,4)`，单位：分） |
| `apikey_cost_ledger` | **新增表 1** | **逐笔收据本**：每笔结算请求插 **1 行**（同时记 `ak_code` 与 `parent_ak_code`），靠 `uk_request_id` 防双扣，也是对账唯一真相源 |
| `billing_outbox_event` | **新增表 2** | **邮局待寄信箱**：同事务暂存“要发给外部组件的消息”（超额告警、财务 MQ），后台扫表寄出 |
| `quota_reconcile_diff` | **新增表 3** | **错账工单本**：登记僵尸超时、孤儿提交、毒消息及三层对账发现的差额，支撑追踪修复 |

#### 新增 3 张表 MySQL 8.0 可执行 DDL

> [!NOTE] 父子 AK 记账取舍
> `apikey_cost_ledger` 单次请求仅插 **1 行**（同时存储 `ak_code` 与 `parent_ak_code`），写入量减半且 `uk_request_id` 语义最干净；`apikey_month_cost` 照常为子 AK 与父 AK 各自累加。所有新增表金额字段统一拍死为 **`DECIMAL(16, 4)`（单位：分）**，与老表精度 1:1 对齐。

```sql
-- 1. 请求级计费流水明细表（防双扣 + 对账唯一真相源）
CREATE TABLE `apikey_cost_ledger` (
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
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='AK请求级计费流水明细表';

-- 2. 事务发件箱表（Outbox Pattern）
CREATE TABLE `billing_outbox_event` (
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
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='计费事务发件箱表';

-- 3. 对账与异常差异工单表
CREATE TABLE `quota_reconcile_diff` (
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
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='配额对账与异常差异工单表';
```

### 5.3 微批落库并发安全与容量延迟评估

- **解决跨月混账、父 AK 热点行锁、InnoDB 死锁与月初无行问题**：
  - 从 Redis Stream 批量拉取结算消息后，在同一个 `@Transactional` MySQL 事务内先逐条执行 `INSERT IGNORE` 写入 `apikey_cost_ledger`（靠 `uk_request_id` 筛掉重放消息）；
  - 仅对首次插入成功（`affected_rows == 1`）的记录，先用 `BigDecimal.valueOf(actualMicroCents, 4)` 转分，再聚合到方法局部变量 **`TreeMap<AkMonthKey, BigDecimal>`**（复合键 `(akCode, month)` 实现 `Comparable`，先按 `akCode` 再按 `month` 字典序升序排序）：
    1. **防跨月零点混账**：跨月批次中同时包含 `2026-12` 与 `2027-01` 时，复合键严格隔离不同账期；
    2. **父子 AK 同图双聚合**：若 `parent_ak_code` 非空，同一笔新流水同时往同一个 `TreeMap` 累加 `(ak_code, month)` 和 `(parent_ak_code, month)`；
    3. **降热点行锁 + 防 InnoDB 死锁**：同批次内属于同一 `(ak_code, month)`（尤其是热点父 AK）的多次消费合并为 1 条更新；`TreeMap` 强制所有消费线程按全局一致的字典序加行锁，彻底消除环路等待死锁；
    4. **无则插入、有则累加**：使用 `INSERT INTO apikey_month_cost (ak_code, month, amount) VALUES (?, ?, ?) ON DUPLICATE KEY UPDATE amount = amount + VALUES(amount)`，单条 SQL 原子处理月初建行与日常累加。
- **吞吐量估算**：
  - 单消费线程最大吞吐量：
    $$\text{TPS}_{\text{single}} = \frac{B}{T_{\text{batch}}}$$
  - 多实例多线程总吞吐量：
    $$\text{TPS}_{\text{total}} = \text{TPS}_{\text{single}} \times M\text{（实例个数）} \times K\text{（每个实例消费线程数）}$$
- **洪峰积压与延迟评估**：
  - 假设消费上限为 `10,000 条/秒`，遭遇 `15,000 条/秒` 的洪峰持续 `60 秒`：
    1. 积压条数：
       $$L = (\text{QPS}_{\text{in}} - \text{TPS}_{\text{consume}}) \times t_{\text{peak}} = (15000 - 10000) \times 60 = 300{,}000 \text{ 条}$$
    2. Redis 内存开销：每条结算小票约 `200 字节`，30 万条 ≈ `60 MB`（Redis 轻松扛住，不会被打爆）。
    3. 最大账单入库延迟（洪峰结束后的追平时间）：
       $$D_{\max} = \frac{L}{\text{TPS}_{\text{consume}}} = \frac{300{,}000}{10{,}000} = 30 \text{ 秒}$$
  - **关键区分**：以上延迟仅为**账单明细入库延迟**，而非**防超扣延迟**——防超扣实时看 Redis 账本，洪峰期间始终 **0 延迟**。
- **Stream 安全裁剪（`XTRIM`）**：日常不依赖过小的 `MAXLEN` 硬裁剪（防止积压时顶掉尚未消费的消息造成丢账），改用大 `MAXLEN` 兜底防 OOM + 定时按消费组已 `XACK` 的最小进度执行 `XTRIM ... MINID` 安全清理。

### 5.4 Outbox 后台扫描器与死信兜底

1. **多实例防重捞机制（MySQL 8.0 `FOR UPDATE SKIP LOCKED`）**：

```sql
SELECT * FROM billing_outbox_event
WHERE status IN (0, 2, 4) AND next_retry_at <= NOW() -- 0=NEW, 2=FAILED, 4=PROCESSING(租约到期捞回)
ORDER BY id ASC
LIMIT 50
FOR UPDATE SKIP LOCKED;
```

- `FOR UPDATE`：实例 1 捞到第 1~50 行后，给这 50 行加上行锁；
- `SKIP LOCKED`：实例 2 同一时刻来扫表，发现前 50 行被锁着，不阻塞死等，直接跳过并捞取第 51~100 行，实现多实例自动分工、互不重捞、互不卡顿；
- **短事务租约优化**：发外部 HTTP/MQ 耗时较长，不长时间占用 DB 行锁——短事务先将抢到的行标为 `4=PROCESSING` 并将 `next_retry_at` 设为租约过期时间（如 `NOW() + 2min`）后立刻提交释锁；发送完成后再更新为 `1=SENT`（若发送实例宕机，租约到期后由扫描器捞回重试）。

2. **状态流转、指数退避重试与死信（`DEAD`）兜底**：
   - **状态流转**：`NEW(0)` → `PROCESSING(4)` → 发送成功 → `SENT(1)`；
   - **失败退避重试**：发送失败时 `retry_count + 1`，若 `< 5` 则标为 `FAILED(2)`，按指数退避将 `next_retry_at` 往后推（如 `5s → 30s → 2min → 10min → 30min`），避免打垮故障下游；
   - **超过 5 次进死信**：状态改为 `DEAD(3)`，扫描器不再自动捞取；同时监控指标检测到 `DEAD > 0` 立即触发告警，人工排查完下游后通过运维接口将状态重置为 `0` 重新投递。

## 6. Anomaly Recovery, Reconciliation & Cache Consistency

### 6.1 僵尸冻结回收器（Reaper / Sweeper）

- **为何不能依赖冻结凭证 Key TTL 自动解冻**：
  - 冻结凭证 Key（`quota:{q:N}:{yyyy-MM}:req:{requestId}`）过期删除时，Redis **不会自动扣减**父子 AK 账本里的 `frozen` 计数；反而会销毁“当初冻结了多少金额”的凭据，造成**永久额度泄漏（Quota Leak）**，导致用户在仍有可用额度时被误判 `429`。
- **过期索引 ZSet 设计（与 4.2 固定分桶 `{q:N}` 对齐）**：
  - **Key 模板**：`quota:{q:N}:freeze:zset`（与账本 Key、请求凭证 Key 共享同一 HashTag `{q:N}`，保证 `FREEZE`/`COMMIT`/`CANCEL` 在单条 Lua 内原子操作零 `CROSSSLOT`）。
  - **Member**：`requestId|akCode|parentAkCode|month`（与 `FREEZE`/`COMMIT`/`CANCEL` 传入参数严格一致，携带账本路由所需字段方便 Reaper 直接拼装 `KEYS[]`）。
  - **Score（`expireAtEpochMs`）**：按请求类型区分，避免短请求长时间锁死额度：
    - 非流式请求：`now + 5min`；
    - 流式请求（SSE）：`now + 35min`（高于 `ChatController` 当前 30min SSE 超时，预留 5min 结算缓冲）。
  - **生命周期与 TTL 约束**：
    - `FREEZE` 时原子 `ZADD` 登记；正常 `COMMIT` / `CANCEL` 时原子 `ZREM` 移出，确保 ZSet 仅包含在途请求、体积极小。
    - 冻结凭证 Key 自身 TTL 设为 `2h`（**远大于最大 `expireAt` 35min**），防止 Reaper 捞出记录前凭证 Key 提前过期蒸发。
- **后台扫描、并发控制与幂等分工**：
  - **扫描机制**：定时任务每 `15~30s` 轮询 64 个分片，执行 `ZRANGEBYSCORE quota:{q:N}:freeze:zset -inf <nowMs> LIMIT 0 200` 捞出超期僵尸请求。
  - **`RLock` 的作用（性能优化，非幂等保证）**：每个分片一把分布式锁（`quota:lock:reaper:{q:N}`），采用 `tryLock(0)` 抢占；抢不到直接跳过扫下一个分片，避免多台网关实例同一秒重复扫描同一分片、浪费 Redis CPU 与 RPC。
  - **Lua 状态机（真正的并发安全与幂等底线）**：无论因锁超时重扫，还是业务线程迟到的 `COMMIT` 与 Reaper 撞车，均由原子 Lua `CANCEL_ZOMBIE` 兜底——**仅当状态仍为 `FROZEN` 且 `nowMs >= expireAt`** 时，才释放父子 AK 的 `frozen`、将状态迁为 `CANCELLED` 并 `ZREM`。
- **异常追踪与告警闭环**：
  - 每成功回收一笔僵尸冻结，异步写入 `quota_reconcile_diff`（`diff_type = 'ZOMBIE_TIMEOUT'`，`diff_key = 'ZOMBIE:' + requestId` 幂等去重）并上报 Prometheus 指标 `quota_zombie_reclaimed_total`；若单位时间内僵尸回收量突增，触发告警排查网关宕机或上游大面积卡死。

### 6.2 SSE 中途断流（无 `usage`）计费兜底

- **处理决策（本地粗估后 `COMMIT`，而非直接 `CANCEL`）**：
  - 当流式输出中途发生客户端断连或上游 TCP 断流、且上游未下发最终 `usage` chunk 时，由于上游模型已实际消费全部输入 Prompt 并生成了已下发的部分输出，**不能直接 `CANCEL` 全额退还**（否则存在恶意客户端在生成末尾主动断连“白嫖”算力的资损漏洞，且与上游账单偏差达 100%）。
  - 在 `StreamCompletionCallback` 终止兜底逻辑中，结合**输入预估 Token** 与 `choiceBuffer` 中**已累计下发文本的字节粗估 Token**（沿用 4.1 轻量字节估算，低 CPU 开销），计算近似 `actualAmt` 并执行正常 **`COMMIT`**（释放冻结、累加 `used`、入 Stream 落库），将与上游真实计费的偏差收敛至约 ±10%~20%。
- **对账标记**：
  - 在 `COMMIT` 时传入 `billingSource = 'ESTIMATED_ON_ABORT'`，经 Redis Stream 透传落入 `apikey_cost_ledger.billing_source`（正常结算为 `UPSTREAM_USAGE`），便于 T+1 与上游厂商账单核对时精准识别近似误差来源。

### 6.3 三层对账体系与“在途时间差”防护

以 MySQL 请求级计费流水表 `apikey_cost_ledger` 为唯一真相源（Source of Truth），建立 **7×24 不停机**的三层对账矩阵：

| 层级 | 核对双方 | 触发周期 | 异常工单类型（`quota_reconcile_diff`） | 修复与告警闭环 |
| :--- | :--- | :--- | :--- | :--- |
| **1. 内账自洽** | `SUM(apikey_cost_ledger.actual_amount)`（按 `(ak_code = :ak OR parent_ak_code = :ak) AND month = :month` 聚合） vs `apikey_month_cost.amount` | 准实时（每小时）/ 日终 | `LEDGER_SUMMARY_DIFF` | 理论上差额必须严格为 **0**；非 0 立即触发 **P0 告警**排查事务/幂等缺陷，禁止静默覆盖 |
| **2. 账实缓存核对** | MySQL `apikey_month_cost.amount` vs Redis 账本 `used` | 低峰期准实时 / T+1 凌晨 | `REDIS_MYSQL_DIFF` | 确认无积压后，小差额走 **`HINCRBY delta` 增量纠偏**并记工单；大差额触发熔断仅告警人工审批 |
| **3. 外账/日志核对** | `apikey_cost_ledger` vs 网关访问日志（RocksDB/ES/Hive）/ 上游账单 | T+1 日终 | `MISSING_BILLING` / `AMOUNT_MISMATCH` | 日志有、流水无（如僵尸误释放但实际有消耗）走带 `request_id` 唯一索引的**幂等补账接口**（`status=3`, `billing_source='RECONCILE_BACKFILL'`）；金额不符输出工单人工核查 |

- **“在途时间差（In-Flight Skew）”防护原则**：
  - **严禁停机对账，严禁在 Redis Stream 仍有待落库积压时用 MySQL 覆盖 Redis**（否则刚 `COMMIT` 进 Redis、尚未被消费者写入 MySQL 的消费会被抹零，人为制造缓存倒挂）。
  - **在线安全纠偏机制**：
    1. 核对前校验对应分片消费组的 **`Pending == 0` 且 `Lag == 0`**（或按固定水位线采样，排除在途窗口）；
    2. 纠偏动作采用 **`HINCRBY delta` 增量修正**而非 `HSET` 绝对值覆写，避免冲掉核对期间新产生的并发消费；
    3. **熔断阈值护栏**：差额低于安全阈值（如 ≤ 1% 且 ≤ 10 元）自动增量纠偏并落 `AUTO_FIXED` 工单；超过阈值仅写 `OPEN` 工单并告警，**禁止自动修改 Redis**，防止异常脚本击穿全站额度。

### 6.4 彻底根治 `@CacheUpdate` 缓存倒挂与冷启动回源

#### 1. 废除 `@CacheUpdate` 与改造前后读写路径对比

彻底**删除 `ApikeyService.recordCost()` 上的 `@CacheUpdate` 注解**，全系统禁止任何业务线程拿 DB 查出的总额去做绝对值 `SET` 覆写 Redis。

- **改造前（旧路径：60s 延迟 + 多实例乱序覆写倒挂）**：
  - **写**：请求结束 → Disruptor → `CostCounter`（纯内存攒 60s）→ `ApikeyService.recordCost()` → MySQL 累加后再 `queryCost` 查出总额 → `@CacheUpdate` 拿绝对值 `SET` 覆写 Redis（多实例乱序覆盖 = 缓存倒挂）。
  - **读**：`MonthQuotaInterceptor`、`RealtimeTtsAdmissionService`、`ApikeyConsoleController` 全部调用 `apikeyService.loadCost()` → 读旧缓存 `apikey:cost:month:`（存在 60s 延迟且可能已被倒挂写小）。
- **改造后（V1 新路径：Redis 仅允许 Lua 原子增量，MySQL 只落账不回写缓存）**：
  - **写路径（全程严禁绝对值 `SET` 覆盖 Redis）**：
    1. **Chat 热路径冻结**：`ChatController` → Lua `FREEZE`（`frozen += frozenAmt`，同时 `ZADD` 进过期 ZSet）；若子/父账本任一缺失返回 `NEED_INIT` → 走冷启动回源后再重试 `FREEZE`。
    2. **统一结算/释放**：请求结束（或断流粗估）→ Lua `COMMIT`（`frozen -= frozenAmt`、`used += actualAmt`、`ZREM`、原子 `XADD` 写 Redis Stream）；全渠道失败/未调上游异常走 Lua `CANCEL`（只减 `frozen` + `ZREM`）；`ENFORCE` 下的非 Chat 端点走 Lua `DIRECT_COMMIT`（不减 `frozen`，直接 `used += actualAmt` + 原子 `XADD`）。完成后标 `quotaSettled = true`，`CostLogHandler` 跳过 `CostCounter`。
    3. **后台落库（只写 MySQL，绝不回写 Redis）**：Stream 消费者微批落 MySQL（`INSERT IGNORE` 流水表 + `TreeMap<AkMonthKey, BigDecimal>` 升序聚合 `ON DUPLICATE KEY UPDATE` 更新 `apikey_month_cost` + 写 `billing_outbox_event`）→ `XACK`。
  - **读路径（已切 `ENFORCE` 的 `rootAkCode` 统一切到读 Redis 实时账本 `quota:{q:N}:{yyyy-MM}:bal:{akCode}`；`OFF` 态仍兼容旧读法）**：
    - **准入粗筛**（`MonthQuotaInterceptor` / `RealtimeTtsAdmissionService`）：读 **`used + frozen`**（已确认消费 + 在途冻结），与 `monthQuota` 比较，实时拦截已打满的 AK；
    - **控制台账单展示**（`ApikeyConsoleController`）：读 **`used`**（本月已确认消费，可附带展示 `frozen`）；
    - **读遇 Key 缺失**：同样触发下方冷启动回源流程，安全装载历史余额后再返回。

#### 2. 冷启动回源防并发倒挂流程

当新系统切流量、月初首单或 Redis 淘汰/重启导致某 AK 账本 Key 缺失时，执行以下安全回源：

```text
FREEZE / DIRECT_COMMIT / 读路径 检查 EXISTS balKey == 0
  ──▶ 返回 NEED_INIT
  ──▶ Java 侧对缺失的 AK（子 AK、父 AK 逐个）获取分布式短锁 Redisson RLock (quota:lock:init:{akCode}:{yyyy-MM})
  ──▶ Double-Check：再次检查 Redis 中 balKey 是否存在
        ├─ 已存在：直接释锁并重试 Lua / 读取（说明抢锁期间前序线程已完成初始化）
        └─ 仍为空：查询 MySQL apikey_month_cost 拿到真实已用金额 dbUsed（无行则为 0，经 QuotaAmountConverter 转微厘）
                   ──▶ 调用 Lua HSETNX 原子初始化 used = dbUsedMicroCents、frozen = 0 并设 TTL=40d
                   ──▶ 释放 RLock，重试一次 Lua / 读取
```

- **为何并发下绝不倒挂**：① `RLock` + Double-Check 将并发回源串行化并挡住 DB 击穿；② 即便极端情况下锁超时发生并发写，底层 **`HSETNX` 仅在字段不存在时才写入**，晚到的旧值 `dbUsed` 绝不会覆盖已累加的新 `used`。
- **与 5.3 节 MySQL `ON DUPLICATE KEY UPDATE` 的核心差异**：
  - **MySQL 缺行** = 真相源里本月消费**确实为 0**，可直接原子“无则插、有则累加”；
  - **Redis 缺 Key** = 可能是缓存丢失/刚切流量，MySQL 里可能已消费接近月上限（如 990/1000 元），**严禁隐式当 0 建 Key 累加**，必须拦截返回 `NEED_INIT` 回源 MySQL 后再放行。

## 7. Rollout, Observability, Fallback & Rollback

### 7.1 四阶段灰度发布计划与零停机保障

- **灰度分桶铁律（必须按 `rootAkCode` 维度）**：
  - 同一父 AK 与其下属所有子 AK 共享同一份父月账本，**严禁按请求随机百分比灰度，也严禁仅灰度某个子 AK**（否则同一客户的消费会被劈分到新 Redis 账本与旧 `CostCounter` 两边，导致账本割裂、额度算废）。
  - 通过无需重启的动态特性开关 `quota.billing.mode`（支持白名单 + `Math.floorMod(rootAkCode.hashCode(), 100)` 稳定哈希分桶），控制整棵父子 AK 树同进同退：
    - `OFF`：100% 走老链路（`MonthQuotaInterceptor` + `CostCounter`）；
    - `SHADOW`：老链路掌握放行/拦截决定权与真实记账；新链路在旁路使用隔离前缀（`shadow:quota:{q:N}:...`）完整试跑 `FREEZE → COMMIT/CANCEL`，**`isShadow = true` 时绝不向正式入库 Redis Stream `XADD`、绝不真正拦截用户、绝不污染真实 `apikey_cost_ledger` 与 `apikey_month_cost`**（仅记录影子比对指标与日志）；
    - `ENFORCE`：正式切入 V1 新链路。

| 阶段 | 模式 | 流量范围 | 持续观察时间 | 进入下一阶段的量化准入条件（Exit Criteria） |
| :--- | :--- | :--- | :--- | :--- |
| **Stage 0：静态发版** | `OFF` | 0%（全量走老链路） | ≥ 30 min | 新增 3 张表 DDL 已就绪（不动老 `apikey_month_cost`）；全集群滚动发版完成，`/actuator/health` 全 `UP`，JVM 内存/GC 及老链路 RT 无回归 |
| **Stage 1：影子双跑** | `SHADOW` | 内部测试 AK + 2~3 个非核心 `rootAkCode` | 24~48 h（覆盖至少 1 个业务高峰 + 1 次凌晨对账） | `FREEZE` P99 < **2ms**；影子总账与老链路真实账单偏差 < **0.01%**；僵尸冻结率 < **0.1%**；零 Redis `infra_error` |
| **Stage 2：渐进切流** | `ENFORCE` | 内部白名单 → `1%` → `10%` → `50%` → `100%`（按 `rootAkCode` 分桶） | 每个台阶 ≥ **24 h**（至少跑完 1 个完整 T+1 对账周期） | 内账自洽差额（`LEDGER_SUMMARY_DIFF`）严格 = **0**；`FREEZE` P99 < **2ms**；429 拦截率无异常突增；`quota_stream_pending` 无持续积压、死信 = **0** |
| **Stage 3：清理旧代码** | `ENFORCE`（全量） | 100% 稳定运行后 | 稳定运行 **7~14 天** | 连续 7 天以上三层对账零异常后，单独提 PR 彻底下线老 `CostCounter` 内存聚合与 `ApikeyService.recordCost()` 遗留路径 |

- **零停机发版与切流衔接**：
  - **零停机滚动发布**：发版期间新老版本共存，所有 DDL 保持向后兼容（只新增 3 张表、不改老表结构）。
    - **首次上线（Stage 0）**：旧版本实例摘流后走 `BellaAutoConf.gracefulShutdown()` 优雅停机并执行 `CostCounter.flush()`；
    - **切入 `ENFORCE` 后的日常滚动发版**：待下线实例若因超长 SSE 流超过宽限期被 `kill -9` 强杀，已 `COMMIT` 账单由 Redis Stream 持久化兜底，未结束的 `FROZEN` 请求由僵尸 Reaper 自动回收解冻。
  - **切流瞬间旧账交接**：某 `rootAkCode` 从 `OFF` 切至 `ENFORCE` 时，老 `CostCounter` 内存可能尚存最近 ≤ 60s 未刷盘消费；切换前可触发一次 `flush`（或依赖冷启动 `NEED_INIT` 回源装载基线 + T+1 日志对账补齐极小窗口差额）。

### 7.2 Redis 故障熔断与分级降级（Tiered Fallback）

- **异常严格隔离**：
  - **业务额度不足（`REJECT_CHILD_QUOTA` / `REJECT_PARENT_QUOTA`）**：Redis 工作正常，必须严格返回 `429`，**绝不计入熔断统计、绝不降级**；
  - **基础设施异常（Redis 连接超时、集群宕机、Lua 执行报错）**：纳入熔断器统计，避免单次超时拖死全部 Tomcat 工作线程导致网关雪崩。
- **熔断器状态机（单次 Redis Lua 超时阈值 `200ms`）**：

```text
[CLOSED 正常] ──(10s 滑动窗口 infra_error > 5% 且样本 ≥ 20，或连续超时 20 次)──▶ [OPEN 跳闸降级]
      ▲                                                                                │
      │                                                                         (冷却 30s 后)
      │                                                                                ▼
(5 个探针全成功) ◀────────────────────────────────────────────────────────── [HALF_OPEN 半开试探]
      │                                                                                │
      └──────────────────────────(任一探针失败，立刻跳回冷却)───────────────────────────┘
```

- **`OPEN` 跳闸态**：0ms 直接跳过 Redis，走下方分级降级逻辑；
- **`HALF_OPEN` 半开恢复逻辑**：冷却 `30s` 后仅放行 **`5` 个试探请求**访问 Redis（其余并发请求继续降级，防止刚恢复虚弱的 Redis 被瞬间流量二次打死）；5 个探针全成功切回 `CLOSED`，任一失败立刻退回 `OPEN` 重新冷却 `30s`。
- **分级降级策略（锚定 `apikey` 表真实字段 `owner_type` & `month_quota`）**：
  1. **个人 / 低额试用高风险 AK（`owner_type == 'person'` 或 `month_quota <= 阈值`）→ `Fail-Closed`**：直接返回 `503 Service Unavailable`，杜绝羊毛党在故障窗口打穿月额度；
  2. **核心企业系统 / 组织 AK（`owner_type IN ('system', 'org')` 且非低额试用）→ `Fail-Open` + 单机本地低水位限流**：跳过 Redis 冻结放行请求保业务不断服，同时用单机本地限流器防止单 AK 刷爆上游；
  3. **恢复后补账闭环**：降级窗口内 `Fail-Open` 放行的请求由现有网关持久化日志（`RocksDBLogRepo`）落盘，Redis 恢复后通过后台/T+1 扫日志走带 `request_id` 唯一索引的**幂等补账接口**（`status=3`, `billing_source='RECONCILE_BACKFILL'`）入账，并增量纠偏 Redis 账本 `used`。

### 7.3 可观测性与告警红线（基于 Micrometer `MeterRegistry`）

复用项目现有 `io.micrometer.core.instrument.MeterRegistry`（参考 `ChatCompletionPrometheusRecorder`），新增 `QuotaMetricsRecorder` 暴露至 `/actuator/prometheus`，划分两类监控红线：

| 指标名称                            | 类型        | 核心 Tags                                                        | 阈值与触发条件                                   | 级别 / 联动动作                        |
| :------------------------------ | :-------- | :------------------------------------------------------------- | :---------------------------------------- | :------------------------------- |
| `quota_freeze_latency`          | `Timer`   | `mode`                                                         | P99 > **50ms** 持续 1 min（预警线：> 5ms）        | **P1 + 自动止损 / 停止放量**             |
| `quota_freeze_total`            | `Counter` | `result` (`ok` / `insufficient` / `need_init` / `infra_error`) | `infra_error` 占比 > **5%** 持续 30s          | **P1 + 应用内熔断器自动跳闸 `OPEN`**       |
| `quota_freeze_total`            | `Counter` | `result="insufficient"`                                        | 429 拦截率较前 1h 基线暴涨 **≥ 5 倍**（疑似估算 Bug 误杀）  | **P1 + 自动回退开关至 `OFF`**           |
| `quota_circuit_breaker_open`    | `Gauge`   | `cluster`                                                      | 值 == **1**（进入降级态）                         | **P1 立即告警值班人**                   |
| `quota_reconcile_internal_diff` | `Gauge`   | `month`                                                        | MySQL 流水汇总 ≠ `apikey_month_cost`（**> 0**） | **P0 资金红线（立即电话告警排查事务 Bug）**      |
| `quota_outbox_dead_total`       | `Counter` | `event_type`                                                   | 死信数 **> 0**                               | **P0/P1 告警（人工排查后重放）**            |
| `quota_stream_pending`          | `Gauge`   | `shard`                                                        | 积压 > **10,000** 条或持续上涨 > 5 min            | **P1 告警（排查消费者/DB 写入瓶颈，不盲目切回入口）** |
| `quota_zombie_reclaimed_total`  | `Counter` | `shard`                                                        | 僵尸冻结回收率 > **0.5%** 或突增                    | **P1 告警（排查实例 OOM 或回调大面积丢失）**     |

### 7.4 30 秒一键回滚 Runbook 与自动止损边界

- **两层止损防线**：
  - **应用内毫秒/秒级自救**：熔断器检测到 Redis 异常超阈值自动跳闸进入分级降级，不依赖人工介入；
  - **监控门禁自动回滚**：灰度期间若触发 `FREEZE` P99 > 50ms（1min）或 429 误杀率暴涨 5 倍，监控告警联动配置接口自动将开关打回 `OFF` 并叫醒值班人。
- **30 秒应急回滚 Runbook（无需重新打包发版）**：
  1. **秒级止血（0~30s）**：在配置中心/Redis 将 `quota.billing.mode` 一键切回 `OFF`（若仅单客户异常，则仅将其 `rootAkCode` 移出白名单）；
  2. **确认止血（30s~1min）**：观察监控大盘，确认 `quota_freeze_total` QPS 归零、网关 429/5xx 错误率回落至正常基线；
  3. **盯紧在途收尾（1~35min）**：保持后台消费（含 PEL 接管）与 Reaper 回收线程运行，持续观察直至 `quota_stream_pending == 0` 且在途 `FROZEN` 全部清零；
  4. **保留现场与复盘**：定位根因修复 Bug 后，重新从 Stage 1 `SHADOW` 走完整验证流程。

> [!WARNING] 回滚期在途数据保护 3 条铁律
> 1. **请求上下文标记位（优雅结账）**：入口 `FREEZE` 成功时在本次请求上下文 `EndpointProcessData` 中写入 `quotaFrozen = true`。即使请求运行中途全局开关已切回 `OFF`，该长流式请求结束时仍根据 `quotaFrozen == true` 正常执行 `COMMIT` / `CANCEL` 立即结账解冻，无需傻等 35 分钟由僵尸扫描兜底；
> 2. **只关入口、绝不停后台**：一键回滚仅阻止新请求进入 `FREEZE`，**绝不能立刻关停 Redis Stream 消费者（含 PEL 接管任务）与僵尸 Reaper**——必须让消费者把已进 Stream 的小票全部落库（直至 `pending == 0`）、让 Reaper 兜底极端 `kill -9` 残留的 `FROZEN`，避免回滚瞬间丢账或永久锁死额度；
> 3. **数据库只增不删**：新增的 3 张表（`apikey_cost_ledger`、`billing_outbox_event`、`quota_reconcile_diff`）**严禁 `DROP`**，完整保留现场流水用于事后对账与根因复盘。
