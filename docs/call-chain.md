# HTTP 调用链路

本文按源码说明一次 `httpc` 调用经过的全部环节。对应源码：

- `httpc/client.go`：`do`（主流程）、`invoke`（重试 / backup）、`attempt` / `send`（单次尝试）
- `govern/lease.go`：`Acquire` / `admit`（服务准入）、`pick`（选实例）
- `httpc/degrade.go`：降级触发与兜底链

## 完整链路

```
client.Do(ctx, "svc", req)
 │
 ① 调用级拦截器（Options.Interceptors → ServiceConfig.Interceptors，洋葱模型，可短路）
 │
 ② 服务准入 Acquire（手动降级、服务限流、服务熔断）── govern，任一步拒绝即返回，不发请求
 │   a. 手动降级开关 SetDegrade  ─────→ 直接走兜底链（不看触发条件；无兜底返回 ErrManualDegrade）
 │   b. QPS 令牌桶               ─────→ ErrRateLimited        ┐
 │   c. 自定义限流 Custom（按 key）─────→ ErrRateLimited        │ 命中降级触发条件？
 │   d. 服务并发（固定 / 自适应） ─────→ ErrConcurrencyLimited │   是 → 兜底链
 │   e. 服务熔断（Open 拒绝 / HalfOpen 探测）→ ErrServiceBreakerOpen ┘   否 → 返回错误
 │   通过：存入重试预算令牌，得到 Lease
 │
 ③ 总超时 ctx（Timeout.Total / req.Timeout）── 覆盖所有尝试和退避等待
 │   其它常用参数（按重要程度）：
 │   · attempt_timeout（单次超时；须小于总超时，超时才能重试）
 │   · max_attempts（最多尝试次数，默认 2，含首次）
 │   · backoff / max_backoff（重试前退避，默认 10ms 起翻倍，上限 200ms）
 │
 ④ invoke：重试 / backup request
 │   ┌─ 第 n 次尝试 ──────────────────────────────────────────
 │   │ ⑤ 选实例 lease.Pick()
 │   │    可用快照：剔除人工摘除、熔断隔离、权重 0
 │   │    健康占比 < panic_threshold → panic 模式，忽略熔断隔离
 │   │    避开本次调用已试过的实例
 │   │    负载均衡：p2c（默认）/ weighted_round_robin / round_robin
 │   │    无实例 → ErrNoAvailableInstance
 │   │ ⑥ 实例并发上限 → 超限 ErrInstanceOverloaded（算一次失败，可换实例）
 │   │ ⑦ 尝试级拦截器（请求副本，如签名）
 │   │ ⑧ 发送（单次超时 attempt_timeout）
 │   │ ⑨ 失败判定 FailureIf → ep.Record(延迟, 失败?)
 │   │    · 更新该实例的 EWMA 延迟（供 P2C 使用）
 │   │    · 实例熔断判断（govern/breaker.go 的 instanceBreaker.record）：
 │   │      连续失败 ≥ 5 次 / 短窗口(50) 错误率 ≥ 50% / 长窗口(500) 错误率 ≥ 20%
 │   │      任一满足 → 隔离该实例（500ms 起，恢复后短期再犯翻倍，上限 30s）
 │   │      → 标记快照需重建，之后的 ⑤ 选实例时被剔除
 │   │    归还实例名额
 │   └────────────────────────────────────────────────────────
 │   成功 → 返回
 │   可重试？（幂等 + RetryIf / 状态码 / 网络错误 / 超时）
 │     且 次数 < max_attempts 且 总超时未到 且 retry 开关开 且 预算够
 │     → 退避等待（指数 + 抖动 / Retry-After）→ 回到 ⑤ 换实例
 │   backup_delay 到期仍未返回 → 在另一实例并发发一份，先回先用
 │
 ⑩ 结束上报（每个 Lease 只上报一次）
 │   短请求 lease.Complete(延迟, 失败?) → 服务熔断、自适应限流样本、慢调用判定
 │   流式   lease.Done(失败?)          → 挂到流关闭时
 │   调用方取消 lease.Cancel()         → 不计入任何统计
 │   归还服务并发名额 / 自定义限流许可
 │
 ⑪ 失败处理
     成功 GET/HEAD → 写入 stale cache
     失败且 degrade 开关开 且 命中触发条件（DegradeIf → Triggers 位掩码）
       → 兜底链：Request.Fallback → 服务 Fallback → stale cache → Static
     否则返回原始错误 / 原始失败响应
```

## 逐层说明

**① 调用级拦截器**
- 包住整个调用，可以修改请求，也可以直接返回响应（短路，比如本地缓存）。
- 只执行一次，重试不会重复经过。

**② 服务准入（手动降级、服务限流、服务熔断）**
- 按 a → e 的顺序检查，失败立即返回，不占用后面的资源。比如 QPS 被拒，就不会去占并发名额。
- 后面某一步拒绝时，前面已经拿到的许可会立即归还。比如熔断拒绝，会退还已占的并发名额。
- 服务熔断在 HalfOpen 状态只放少量探测请求通过。这些请求的结果决定熔断是关闭还是重新打开。
- 这一层的计数都在当前进程内，HTTP 和 WS 共用。

**③ 总超时**
- 包括所有尝试和退避等待。
- 超时以后不再重试；退避等待中途到期也会立即返回。
- 只设置了总超时时，单次超时等于总超时，第一次超时就把时间用完了，不会再重试。想重试超时，要让 `attempt_timeout` 小于 `timeout`。
- 除总超时外，最常用的三个参数（按重要程度）：

  | TOML（`[http]` / `[http.retry]`） | 代码 | 默认 | 作用 |
  |---|---|---|---|
  | `attempt_timeout` | `Timeout.Attempt` / `req.AttemptTimeout` | 等于总超时 | 单次尝试超时；流式请求中是首包（响应头）超时 |
  | `max_attempts` | `Retry.MaxAttempts` / `req.MaxAttempts` | 2 | 最多尝试次数（含首次），1 表示不重试 |
  | `backoff` / `max_backoff` | `Retry.Backoff` / `Retry.MaxBackoff` | 10ms / 200ms | 重试前等待，指数增长并带随机抖动，计入总超时 |

  ```toml
  [http]
  timeout         = "3s"
  attempt_timeout = "1s"
  [http.retry]
  max_attempts = 2
  backoff      = "10ms"
  max_backoff  = "200ms"
  ```

**④ 重试与 backup**
- 只有幂等方法会重试。`NoRetry` 关闭重试，`BodyReader` 流式上传不重试。
- 每次重试都会重新选实例，并避开已试过的。`prefer_other_tag` 可以要求换机房。
- 重试前退避等待：默认从 10ms 起指数增长，带随机抖动，上限 200ms；也可以用 `respect_retry_after` 或 `backoff_func`。
- 重试预算按请求量比例限制（默认 10%），防止下游故障时重试把流量放大。
- backup 是对冲请求：等待 `backup_delay` 后仍没有返回，就向另一个实例再发一份。backup 也消耗预算，流式请求不发 backup。

**⑤ 选实例**
- 选实例无锁，只读一份可用实例快照。熔断、摘除、列表更新只打一个标记，下次选实例时才重建快照。
- 负载均衡（`[balancer] type`），常用三种：

  | 类型 | 选法 | 适用 |
  |---|---|---|
  | `p2c`（默认） | 随机取两个实例，比较 (EWMA 延迟 + 1ms) × (在途 + 1) / 有效权重，选小的；失败样本会推高延迟 | 大多数场景，自动避开慢实例和故障实例 |
  | `weighted_round_robin` | 平滑加权轮询，按权重比例依次分配 | 需要严格按权重分流（如按机器规格） |
  | `round_robin` | 依次轮询，忽略权重 | 实例完全同质、只要均匀分摊 |

  此外还有 `weighted_random`，也可以在 Registry 注册自定义均衡器（如基于 `HashKey` 的一致性哈希）。
- 有效权重 = 配置权重 × 慢启动系数 × 排空系数。

**⑥ 实例并发上限**
- 单个实例的在途请求满了，就视为过载，换下一个实例。

**⑦ 尝试级拦截器**
- 每次尝试都会执行，作用在请求副本上，所以签名、时间戳这类修改不会在重试之间累积。

**⑧ 发送**
- 非流式请求读完整个响应体，有大小上限（`MaxResponseBytes`）。
- 流式请求的单次超时只管到收到响应头（首包），之后由 `IdleTimeout` 管理。

**⑨ 失败判定与实例熔断**
- **失败判定**（`httpc`）：网络错误、超时、状态码 ≥ 500 算失败；`FailureIf` 可以自定义（比如按响应体里的业务码）。被 backup 取消的请求、调用方主动取消的请求、响应体超限，都不上报。
- **上报**：`ep.Record(延迟, 失败?)` → `Instance.record`（`govern/instance.go`），做两件事：
  1. 更新该实例的 EWMA 延迟，供 P2C 比较；失败样本按「至少 100ms 或当前均值的 2 倍」计，让 P2C 少选故障实例。
  2. 实例熔断开启时，交给 `instanceBreaker.record`（`govern/breaker.go`）判断是否隔离。
- **隔离条件**（`[instance_breaker]`，任一满足即隔离）：

  | 条件 | 默认 | 作用 |
  |---|---|---|
  | 连续失败次数 | 5 | 快速发现彻底宕机的实例 |
  | 短窗口错误率 | 约 50 次内 ≥ 50% | 发现突发的大量失败 |
  | 长窗口错误率 | 约 500 次内 ≥ 20% | 发现持续的低比例失败 |

- **隔离后**：隔离 500ms 起；恢复后短时间内再次被隔离则时长翻倍，上限 30s。隔离期间的结果不计入。隔离会标记快照需要重建，之后的 ⑤ 选实例时剔除该实例；到期后自动恢复，并按慢启动逐步加回流量。
- 实例熔断只影响单个实例；服务熔断在 ⑩ 按整次调用统计。

**⑩ 服务级上报**
- 每个 Lease 只上报一次，无论重试了几次。
- 实例熔断看的是「每次尝试」，服务熔断看的是「每次调用」。
- 流式响应的资源在流关闭时按后进先出释放：实例名额 → 单次尝试 ctx → invoke ctx → 总超时 ctx → `Lease.Done`。

**⑪ 降级**
- 手动降级在 ② 就进入兜底，不看触发条件。
- 自动降级要同时满足两个条件：`degrade` 开关打开，且命中触发条件（默认：限流、熔断、无实例、超时、错误）。
- 收到失败响应（比如 500）时，默认原样返回这个响应，不降级；`TriggerAll` 包含失败响应，会降级。

## 三个容易混淆的点

| 问题 | 答案 |
|---|---|
| 限流被拒会重试吗？ | 不会。准入阶段就返回了，只看是否降级 |
| 实例熔断和服务熔断有什么区别？ | 实例熔断：每次尝试都上报，隔离单个实例，选实例时跳过。服务熔断：每次调用上报一次，打开后整个服务在准入阶段拒绝 |
| 重试和降级的先后顺序？ | 先在服务内部换实例重试，重试全部失败后才降级。跨供应商切换在更上层的 router 里做 |
