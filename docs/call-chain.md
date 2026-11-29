# HTTP 调用链路

本文说明一次 `httpc` 调用从发起到返回经过的全部环节。

**阅读建议：**
- 第一次看：读「30 秒版」和「两个层面」，再看「场景走查」。
- 排查问题：直接查「错误速查」和「排查对照」。
- 调参数：查「想调什么，改哪里」。
- 想了解每一步的细节：看「完整链路」和「逐层说明」。

## 在整体架构中的位置

```
router（在多个供应商之间选择、切换）      ← 跨供应商重试在这里
  └ provider（每个供应商一个适配器，统一能力接口）
      └ httpc / ws（协议客户端）          ← 本文描述的链路
          └ govern（治理核心：限流、熔断、选实例……）
```

本文只讲一个服务**内部**的链路：同一个服务的多个实例之间如何选择、重试、熔断和降级。换另一个供应商（另一个服务）由上层的 router 负责。

## 30 秒版

```
请求
 → 服务准入：手动降级？限流？服务熔断？        ── 拒绝：不重试，按配置降级兜底
 → 选实例：跳过人工摘除、熔断隔离的实例，负载均衡选一个
 → 发送：单次超时
 → 失败：在总超时内换一个实例重试（有次数和预算限制）
 → 上报：实例熔断按每次尝试统计，服务熔断按整次调用统计
 → 最终仍失败：命中触发条件则降级兜底（Fallback / 缓存 / 静态响应）
```

## 两个层面

一次调用的治理分成两层（术语见文末「术语表」），链路图中分别用 `║`（服务层面）和 `│`（实例层面）标出：

| | 服务层面 | 实例层面 |
|---|---|---|
| 治理对象 | 整个下游服务 | 服务下的单个实例（host:port） |
| 许可 | `Lease`：每次调用一个，② 获取，⑩ 归还 | `Endpoint`：每次尝试一个，⑤ 获取，⑨ 归还 |
| 统计粒度 | 每次调用（不论重试几次）上报一次 | 每次尝试都上报 |
| 限流 | QPS、自定义限流（按 key）、服务并发（固定 / 自适应） | 实例并发上限 |
| 熔断 | 服务熔断：⑩ 上报，打开后在 ② 拒绝整个服务的调用 | 实例熔断：⑨ 上报，隔离后在 ⑤ 跳过该实例 |
| 人工操作 | 手动降级、运行时开关 | 人工摘除 / 排空、调权重 |
| 超时 | 总超时（含所有尝试和退避） | 单次超时 |
| 失败后 | 降级兜底（Fallback / stale cache / Static） | 换实例重试（受服务层面的重试预算约束） |

判断一个问题属于哪层：问的是「这个服务还能不能调」，看服务层面；问的是「这次请求发给哪台机器、这台机器能不能用」，看实例层面。

## 完整链路

```
client.Do(ctx, "svc", req)
 │
 ① 客户端级拦截器 → 服务级拦截器（每次调用各执行一次；洋葱模型，可短路）
 │
 ╔══ 服务层面（Lease：每次调用一个，② 获取 → ⑩ 归还）══════════════════════
 ║
 ║ ② 服务准入 Acquire（手动降级、服务限流、服务熔断）── 任一步拒绝即返回，不发请求
 ║   a. 手动降级开关 SetDegrade  ─────→ 直接走兜底链（不看触发条件；无兜底返回 ErrManualDegrade）
 ║   b. QPS 令牌桶               ─────→ ErrRateLimited        ┐
 ║   c. 自定义限流 Custom（按 key）─────→ ErrRateLimited        │ 命中降级触发条件？
 ║   d. 服务并发（固定 / 自适应） ─────→ ErrConcurrencyLimited │   是 → 兜底链
 ║   e. 服务熔断（Open 拒绝 / HalfOpen 探测）→ ErrServiceBreakerOpen ┘   否 → 返回错误
 ║   通过：存入重试预算令牌，得到 Lease
 ║
 ║ ③ 总超时 ctx（Timeout.Total / req.Timeout）── 覆盖所有尝试和退避等待
 ║   其它常用参数（按重要程度）：
 ║   · attempt_timeout（单次超时；须小于总超时，超时才能重试）
 ║   · max_attempts（最多尝试次数，默认 2，含首次）
 ║   · backoff / max_backoff（重试前退避，默认 10ms 起翻倍，上限 200ms）
 ║
 ║ ④ invoke：重试 / backup request
 ║   ┌── 实例层面（Endpoint：第 n 次尝试一个，⑤ 获取 → ⑨ 归还）──────────
 ║   │ ⑤ 选实例 lease.Pick()
 ║   │    可用快照：剔除人工摘除、熔断隔离、权重 0
 ║   │    健康占比 < panic_threshold → panic 模式，忽略熔断隔离
 ║   │    避开本次调用已试过的实例
 ║   │    负载均衡：p2c（默认）/ weighted_round_robin / round_robin
 ║   │    无实例 → ErrNoAvailableInstance
 ║   │ ⑥ 实例并发上限 → 超限 ErrInstanceOverloaded（算一次失败，可换实例）
 ║   │ ⑦ 尝试级拦截器（请求副本，如签名）
 ║   │ ⑧ 发送（单次超时 attempt_timeout）
 ║   │ ⑨ 失败判定 FailureIf → ep.Record(延迟, 失败?)
 ║   │    · 更新该实例的 EWMA 延迟（供 P2C 使用）
 ║   │    · 实例熔断判断（govern/breaker.go 的 instanceBreaker.record）：
 ║   │      连续失败 ≥ 5 次 / 短窗口(50) 错误率 ≥ 50% / 长窗口(500) 错误率 ≥ 20%
 ║   │      任一满足 → 隔离该实例（500ms 起，恢复后短期再犯翻倍，上限 30s）
 ║   │      → 标记快照需重建，之后的 ⑤ 选实例时被剔除
 ║   │    归还实例名额 ep.Release()
 ║   └────────────────────────────────────────────────────────────────
 ║   成功 → 返回
 ║   可重试？（幂等 + RetryIf / 状态码 / 网络错误 / 超时）
 ║     且 次数 < max_attempts 且 总超时未到 且 retry 开关开 且 重试预算够
 ║     → 退避等待（指数 + 抖动 / Retry-After）→ 回到 ⑤ 换实例
 ║   backup_delay 到期仍未返回 → 在另一实例并发发一份，先回先用
 ║
 ║ ⑩ 结束上报（每个 Lease 只上报一次）
 ║   短请求 lease.Complete(延迟, 失败?) → 服务熔断、自适应限流样本、慢调用判定
 ║   流式   lease.Done(失败?)          → 挂到流关闭时
 ║   调用方取消 lease.Cancel()         → 不计入任何统计
 ║   归还服务并发名额 / 自定义限流许可
 ║
 ║ ⑪ 失败处理（Lease 已结束，按服务配置降级）
 ║   成功 GET/HEAD → 写入 stale cache
 ║   失败且 degrade 开关开 且 命中触发条件（DegradeIf → Triggers 位掩码）
 ║     → 兜底链：Request.Fallback → 服务 Fallback → stale cache → Static
 ║   否则返回原始错误 / 原始失败响应
 ╚════════════════════════════════════════════════════════════════════
```

## 逐层说明

**① 客户端级 / 服务级拦截器**（入口，不属于治理层面）
- 拦截器分三种，按配置位置命名：

  | 叫法 | 配置位置 | 执行次数 | 在链路中的位置 | 适合做什么 |
  |---|---|---|---|---|
  | 客户端级 | `httpc.Options.Interceptors`（只能用代码配置） | **每次调用一次** | ①，在服务准入（限流）之前 | 对所有服务都要做的事：日志、指标、链路追踪 |
  | 服务级 | `ServiceConfig.Interceptors` / TOML `[http] interceptors` | **每次调用一次** | ①，在客户端级之内、服务准入之前 | 只对这个服务做的事：注入 token、设置 `LimitKey`、本地缓存 |
  | 尝试级 | `ServiceConfig.AttemptInterceptors` / TOML `[http] attempt_interceptors` | 每次发送一次（含重试、backup） | ⑦，选好实例之后、发送之前 | 每次发送都要重做的事：签名、时间戳、重试序号 |

- 客户端级和服务级都是**每次调用只执行一次**，重试不会重复经过；它们包住整个调用（含准入、重试、降级兜底），`next` 返回的是最终结果（可能是兜底响应）。
- 因为在服务准入之前执行，所以可以在这里设置限流用的 `LimitKey`；尝试级拦截器执行时限流已经做完，设置了也不生效。
- 可以修改请求，也可以不调用 `next` 直接返回（短路，比如本地缓存）。注意这两级拿到的是调用方传入的原始 `req`，修改会影响调用方手里的对象。

**② 服务准入（手动降级、服务限流、服务熔断）**【服务层面】
- 按 a → e 的顺序检查，失败立即返回，不占用后面的资源。比如 QPS 被拒，就不会去占并发名额。
- 后面某一步拒绝时，前面已经拿到的许可会立即归还。比如熔断拒绝，会退还已占的并发名额。
- 服务熔断在 HalfOpen 状态只放少量探测请求通过。这些请求的结果决定熔断是关闭还是重新打开。
- 这一层的计数都在当前进程内，HTTP 和 WS 共用。

**③ 总超时**【服务层面】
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

**④ 重试与 backup**【服务层面：决定是否再试、受重试预算约束；每次尝试进入实例层面】
- 只有幂等方法会重试。`NoRetry` 关闭重试，`BodyReader` 流式上传不重试。
- 每次重试都会重新选实例，并避开已试过的。`prefer_other_tag` 可以要求换机房。
- 重试前退避等待：默认从 10ms 起指数增长，带随机抖动，上限 200ms；也可以用 `respect_retry_after` 或 `backoff_func`。
- 重试预算按请求量比例限制（默认 10%），防止下游故障时重试把流量放大。
- backup 是对冲请求：等待 `backup_delay` 后仍没有返回，就向另一个实例再发一份。backup 也消耗预算，流式请求不发 backup。

**⑤ 选实例**【实例层面】
- 选实例无锁，只读一份可用实例快照。熔断、摘除、列表更新只打一个标记，下次选实例时才重建快照。
- 负载均衡（`[balancer] type`），常用三种：

  | 类型 | 选法 | 适用 |
  |---|---|---|
  | `p2c`（默认） | 随机取两个实例，比较 (EWMA 延迟 + 1ms) × (在途 + 1) / 有效权重，选小的；失败样本会推高延迟 | 大多数场景，自动避开慢实例和故障实例 |
  | `weighted_round_robin` | 平滑加权轮询，按权重比例依次分配 | 需要严格按权重分流（如按机器规格） |
  | `round_robin` | 依次轮询，忽略权重 | 实例完全同质、只要均匀分摊 |

  此外还有 `weighted_random`，也可以在 Registry 注册自定义均衡器（如基于 `HashKey` 的一致性哈希）。
- 有效权重 = 配置权重 × 慢启动系数 × 排空系数。

**⑥ 实例并发上限**【实例层面】
- 单个实例的在途请求满了，就视为过载，换下一个实例。

**⑦ 尝试级拦截器**【实例层面】
- 每次尝试都会执行（含重试和 backup），作用在请求副本上，所以签名、时间戳这类修改不会在重试之间累积。
- 执行时实例已经选好，可以用 `httpc.AttemptFromContext(ctx)` 拿到服务名、实例地址和尝试序号。
- 单次超时从发送开始计算，拦截器在 `next` 之前花的时间不计入单次超时，但计入总超时。
- `next` 返回时实例熔断已经统计完；在 `next` 之后修改结果，只影响是否重试和返回内容。

**⑧ 发送**【实例层面】
- 非流式请求读完整个响应体，有大小上限（`MaxResponseBytes`）。
- 流式请求的单次超时只管到收到响应头（首包），之后由 `IdleTimeout` 管理。

**⑨ 失败判定与实例熔断**【实例层面】
- **失败判定**（`httpc`）：网络错误、超时、状态码 ≥ 500 算失败；`FailureIf` 可以自定义（比如按响应体里的业务码）。被 backup 取消的请求、调用方主动取消的请求、响应体超限，都不上报。
- **上报**：每次尝试结束后把「延迟、是否失败」上报给该实例，做两件事：
  1. 更新该实例的 EWMA 延迟，供 P2C 比较；失败样本按「至少 100ms 或当前均值的 2 倍」计，让 P2C 少选故障实例。
  2. 实例熔断开启时，判断是否需要隔离该实例（代码位置见文末「源码索引」）。
- **隔离条件**（`[instance_breaker]`，任一满足即隔离）：

  | 条件 | 默认 | 作用 |
  |---|---|---|
  | 连续失败次数 | 5 | 快速发现彻底宕机的实例 |
  | 短窗口错误率 | 约 50 次内 ≥ 50% | 发现突发的大量失败 |
  | 长窗口错误率 | 约 500 次内 ≥ 20% | 发现持续的低比例失败 |

- **隔离后**：隔离 500ms 起；恢复后短时间内再次被隔离则时长翻倍，上限 30s。隔离期间的结果不计入。隔离会标记快照需要重建，之后的 ⑤ 选实例时剔除该实例；到期后自动恢复，并按慢启动逐步加回流量。
- 实例熔断只影响单个实例；服务熔断在 ⑩ 按整次调用统计。

**⑩ 结束上报**【服务层面】
- 每个 Lease 只上报一次，无论重试了几次。
- 实例熔断看的是「每次尝试」，服务熔断看的是「每次调用」。
- 流式响应的资源在流关闭时按后进先出释放：实例名额 → 单次尝试 ctx → invoke ctx → 总超时 ctx → `Lease.Done`。

**⑪ 降级**【服务层面】
- 手动降级在 ② 就进入兜底，不看触发条件。
- 自动降级要同时满足两个条件：`degrade` 开关打开，且命中触发条件（默认：限流、熔断、无实例、超时、错误）。
- 收到失败响应（比如 500）时，默认原样返回这个响应，不降级；`TriggerAll` 包含失败响应，会降级。

## 场景走查

以下场景都按这套配置：2 个实例 A、B；`timeout = "3s"`，`attempt_timeout = "1s"`，`max_attempts = 2`，其余为默认值。

**场景 1：正常成功**
1. ① → ② 准入通过，拿到 Lease。
2. ⑤ 选中 A → ⑧ 发送，50ms 返回 200 → ⑨ A 记一次成功。
3. ⑩ 服务熔断记一次成功；统计 `requests`、`successes` 各加 1。
4. 返回响应，`resp.Attempts = 1`。

**场景 2：实例 A 超时，换 B 成功**
1. ⑤ 选中 A → ⑧ 1s 后单次超时 → ⑨ A 记一次失败（连续失败 1 次，未达到 5 次，不隔离）。
2. ④ 判断可以重试：超时可重试，次数 1 < 2，总超时还剩约 2s，重试预算够。
3. 退避约 5～10ms → ⑤ 避开 A，选中 B → ⑧ 50ms 返回 200 → ⑨ B 记一次成功。
4. ⑩ 服务熔断记**一次成功**（整次调用最终成功）；`retries` 加 1。
5. 调用方拿到正常响应，耗时约 1.06s，`resp.Attempts = 2`。

**场景 3：服务被限流**
1. ② QPS 令牌桶没有令牌 → `ErrRateLimited`，没有拿到 Lease，也不会发出请求。
2. 不重试（限流说明服务整体繁忙，重试只会更糟）；不计入任何熔断；`rate_limited` 加 1。
3. ⑪ 默认触发条件包含限流：配置了兜底就返回兜底结果，否则把 `ErrRateLimited` 返回给调用方。

**场景 4：实例 A 宕机（连接被拒绝）**
1. 发往 A 的请求立即失败，靠重试换到 B，调用方基本无感。
2. A 连续失败 5 次 → 隔离 500ms，发出 `instance_isolated` 事件；之后 ⑤ 选实例时跳过 A。
3. 500ms 后 A 恢复（`instance_recovered` 事件），先只分到少量流量（慢启动）；如果马上又失败，再次隔离，时长翻倍为 1s、2s……最长 30s。

**场景 5：大部分实例被熔断隔离（panic 模式）**
1. 假设有 10 个实例，8 个被隔离，健康占比 20% < `panic_threshold`（0.3）。
2. 进入 panic 模式（`panic_mode_on` 事件）：选实例时忽略熔断隔离，10 个实例都参与分配（人工摘除的仍然排除）。
3. 目的是避免剩下 2 个实例被全部流量压垮。健康占比回升后自动退出 panic 模式。

**场景 6：整个服务故障（服务熔断）**
1. 启用 `[service_breaker]` 后，10s 窗口内请求数 ≥ 20、且错误率 ≥ 50% → 熔断打开（`breaker_state_change` 事件）。
2. 之后 5s 内，所有调用在 ② 直接返回 `ErrServiceBreakerOpen`，不发请求；默认触发降级。
3. 5s 后进入半开状态，放 3 个探测请求：全部成功则关闭熔断，任一失败则重新打开。

## 错误速查

「实例熔断」看这一次尝试，「服务熔断」看整次调用的最终结果。

| 错误 / 情况 | 产生步骤 | 会重试吗 | 实例熔断 | 服务熔断 | 默认降级 |
|---|---|---|---|---|---|
| `ErrManualDegrade` | ② | 否 | 不计 | 不计 | 强制走兜底；无兜底则返回该错误 |
| `ErrRateLimited` / `ErrConcurrencyLimited` | ② | 否 | 不计 | 不计 | 是 |
| `ErrServiceBreakerOpen` | ② | 否 | 不计 | 不计 | 是 |
| `ErrNoAvailableInstance` | ⑤ | 否 | 不计 | 计失败 | 是 |
| `ErrInstanceOverloaded` | ⑥ | 是，换实例 | 不计 | 看最终结果 | 是 |
| 连接错误 | ⑧ | 是 | 计失败 | 看最终结果 | 是 |
| 单次超时 | ⑧ | 是（总超时未到时） | 计失败 | 看最终结果 | 是 |
| 总超时 | ③ | 否 | 进行中的尝试计失败 | 计失败 | 是 |
| 502 / 503 / 504 响应 | ⑧ | 是 | 计失败 | 看最终结果 | 否，原样返回响应 |
| 500 等其它 5xx 响应 | ⑧ | 否 | 计失败 | 计失败 | 否，原样返回响应 |
| 4xx 响应 | ⑧ | 否 | 计成功 | 计成功 | 否，原样返回响应 |
| 响应体超过 `max_response_bytes` | ⑧ | 否 | 不计 | 计失败 | 是 |
| 调用方取消 ctx | 任意 | 否 | 不计 | 不计 | 按「其它错误」处理 |

说明：
- 表中是默认行为。可重试的状态码由 `retry_on_status` 决定，算不算失败由 `failure_status_min` / `failure_status_codes` / `failure_rules` / `FailureIf` 决定，降级条件由 `triggers` / `DegradeIf` 决定。
- 5xx 响应默认不降级，调用方能拿到原始响应；`triggers = ["all"]` 时也会降级。
- 判断错误类型用 `errors.Is(err, httpc.ErrRateLimited)` 等；`httpc.IsLimited(err)` 判断限流，`httpc.IsTimeout(err)` 判断超时。

## 流式与 WebSocket 的差异

链路的骨架相同（准入 → 选实例 → 发送 → 上报），差异如下：

| | 普通 HTTP | 流式 HTTP（SSE 等） | WebSocket |
|---|---|---|---|
| 单次超时的含义 | 整个请求 | 只管到收到响应头（首包） | 握手超时 |
| 之后的超时 | — | `IdleTimeout`：两次收到数据的最大间隔 | 空闲、首包、写超时、最长会话时长 |
| 重试 | 失败即可重试 | 只在收到首包前重试 | 只在握手阶段重试；会话中断由 `OnReconnect` 决定 |
| backup 请求 | 支持 | 不发 | 不发 |
| 实例熔断上报 | 每次尝试结束时 | 收到首包时；中途断流不计 | 握手失败立即上报；握手成功的连接在结束时上报一次 |
| 服务层面结束 | `Complete`（作为自适应限流的延迟样本） | `Done`，在流关闭时 | `Done`，在连接关闭时 |
| 并发名额的含义 | 在途请求数 | 在途的流 | 同时在线的会话数 |
| 资源释放 | 返回前全部释放 | 流关闭时按后进先出释放 | 会话结束时统一释放 |

使用流式响应时，一定要读完或 `Close()`，否则名额不会归还。

## 想调什么，改哪里

| 需求 | 步骤 | 配置（TOML） | 默认 |
|---|---|---|---|
| 限制服务总流量 | ② | `[rate_limit] qps` / `burst` | 不限 |
| 限制同时在途请求数 | ② | `[rate_limit] max_concurrency`，或 `[rate_limit.adaptive]` 自适应 | 不限 |
| 按租户 / 用户限流 | ② | `[[rate_limit.keyed]]` | 无 |
| 整个服务故障时快速失败 | ② ⑩ | `[service_breaker] err_rate` / `min_requests` / `open_duration` | 关闭；启用后 50% / 20 / 5s |
| 调用总耗时上限 | ③ | `[http] timeout` | 3s |
| 单次请求超时 | ⑧ | `[http] attempt_timeout` | 等于 `timeout` |
| 重试次数 | ④ | `[http.retry] max_attempts` | 2（含首次） |
| 哪些状态码重试 | ④ | `[http.retry] retry_on_status` | 502 / 503 / 504 |
| 重试间隔 | ④ | `[http.retry] backoff` / `max_backoff` | 10ms / 200ms |
| 防止重试放大流量 | ④ | `[retry_budget] ratio` / `burst` | 10% / 20 |
| 降低长尾延迟 | ④ | `[http.retry] backup_delay` | 关闭 |
| 负载均衡算法 | ⑤ | `[balancer] type` | `p2c` |
| 重试时换机房 | ⑤ | `[balancer] prefer_other_tag` | 不启用 |
| 实例恢复后流量回升速度 | ⑤ | `[protection] warmup` | 60s |
| 单个实例过载保护 | ⑥ | `[rate_limit] instance_max_concurrency` | 不限 |
| 坏实例摘除得更快 / 更慢 | ⑨ | `[instance_breaker] consecutive_failures` / `short_err_rate` / `min_isolation` | 5 / 50% / 500ms |
| 哪些响应算失败 | ⑨ | `[http] failure_status_min` / `failure_status_codes`，`[[http.failure_rules]]` | 状态码 ≥ 500 |
| 降级触发条件 | ⑪ | `[http.degrade] triggers` / `skip_paths` / `only_paths` | 限流、熔断、无实例、超时、错误 |
| 降级兜底内容 | ⑪ | `[http.degrade] stale_cache_ttl` / `fallback_service`，`[http.degrade.static]` | 无 |

所有配置项及注释见 `examples/config/template.toml.example`。大部分能力可以在运行时开关（Admin 的 `features` 接口），不用改配置。

## 排查对照

统计从 Admin 的 `GET /services/{svc}` 查看（或代码中 `Governor.Stats`），事件通过 `OnEvent` 回调接收。

| 现象 | 对应步骤 | 看哪里 |
|---|---|---|
| 大量 `ErrRateLimited` / `ErrConcurrencyLimited` | ② | `rate_limited`；`inflight` 与 `concurrency_limit`；`features` 中限流是否打开 |
| 所有调用都被拒绝 | ② | `manual_degrade`（手动降级）；`breaker_state`、`breaker_rejected`；`breaker_state_change` 事件 |
| 某个实例不接流量 | ⑤ | `instances[].state`：`disabled`（人工摘除）/ `draining`（排空）/ `isolated`（熔断，看 `isolated_until`）/ `zero_weight` |
| 恢复的实例流量偏少 | ⑤ | `instances[].effective_weight`（慢启动期间低于 `weight`） |
| `ErrNoAvailableInstance` | ⑤ | `no_instance`；`instances` 是否为空或全部被摘除；`panic_mode`；动态实例看 `retained_instances` |
| 某个实例被频繁隔离 | ⑨ | `instances[].isolations`、`failures`；`instance_isolated` / `instance_recovered` 事件 |
| 延迟高 | ⑧ | `instances[].latency_ms`（EWMA）、`inflight` |
| 重试 / backup 很多 | ④ | `extensions.http.retries` / `backups` |
| 降级次数多 | ⑪ | `extensions.http.degraded`；结合上面的拒绝原因一起看 |

## 三个容易混淆的点

| 问题 | 答案 |
|---|---|
| 限流被拒会重试吗？ | 不会。准入阶段就返回了，只看是否降级 |
| 实例熔断和服务熔断有什么区别？ | 实例熔断：每次尝试都上报，隔离单个实例，选实例时跳过。服务熔断：每次调用上报一次，打开后整个服务在准入阶段拒绝 |
| 重试和降级的先后顺序？ | 先在服务内部换实例重试，重试全部失败后才降级。跨供应商切换在更上层的 router 里做 |

## 术语表

| 术语 | 含义 |
|---|---|
| Lease | 服务层面的许可：一次调用在准入时获得，持有服务并发名额、熔断探测资格和重试上下文，调用结束时归还 |
| Endpoint | 实例层面的许可：每次尝试选中一个实例时获得，持有实例并发名额，尝试结束时归还 |
| 可用快照 | 当前可分配流量的实例列表。实例状态变化时只标记需要重建，下次选实例时才重建，选实例本身不加锁 |
| P2C | Power of Two Choices：随机取两个实例，选负载更低的。默认的负载均衡算法 |
| EWMA | 指数加权移动平均。用来平滑每个实例的延迟，新样本占 20% |
| 有效权重 | 配置权重 × 慢启动系数 × 排空系数，决定实例实际分到的流量 |
| 慢启动（warmup） | 实例恢复或新加入后，流量在 60s 内从 10% 逐步升到 100% |
| 排空（drain） | 人工摘除的一种方式：权重在一段时间内逐步降到 0，而不是立即摘除 |
| panic 模式 | 健康实例占比过低时，忽略熔断隔离，让所有实例都参与分配，避免剩余实例被压垮 |
| 重试预算 | 重试量占正常请求量的比例上限（默认 10%），防止故障时重试放大流量 |
| backup request | 对冲请求：一个请求迟迟不返回时，再向另一个实例发一份，取先返回的结果 |
| stale cache | 降级时返回最近一次成功的响应（仅 GET / HEAD） |
| 半开（HalfOpen） | 服务熔断打开一段时间后，放少量探测请求，用结果决定恢复还是继续熔断 |

## 源码索引

| 步骤 | 源码位置 |
|---|---|
| ① 客户端级 / 服务级拦截器 | `httpc/interceptor.go`：`chainInterceptors`；`httpc/client.go`：注册时组装（客户端级在外层） |
| ② 服务准入 | `govern/lease.go`：`Service.Acquire` → `admit` |
| ③④ 超时、重试、backup | `httpc/client.go`：`service.do`、`timeouts`、`invoke`、`backoffFor`；`httpc/retry.go`：`wantRetry` |
| ⑤ 选实例 | `govern/lease.go`：`Lease.Pick` → `Service.pick`；`govern/cluster.go`：`rebuild`（可用快照、panic 模式） |
| ⑥ 实例并发上限 | `govern/instance.go`：`Instance.acquire` |
| ⑦⑧ 单次尝试与发送 | `httpc/client.go`：`attempt`、`send`、`attemptStream`（流式）；流式响应体与 SSE 解析见 `httpc/stream.go` |
| ⑨ 失败判定与实例熔断 | `httpc/failure.go`：`isFailure`；`govern/lease.go`：`Endpoint.Record`；`govern/instance.go`：`Instance.record`（EWMA）；`govern/breaker.go`：`instanceBreaker.record`（隔离判断） |
| ⑩ 结束上报 | `govern/lease.go`：`Lease.Complete` / `Done` / `Cancel`；`govern/breaker.go`：`serviceBreaker.done` |
| ⑪ 降级 | `httpc/degrade.go`：`triggeredBy`、`fallback`；`httpc/client.go`：`tryDegrade` |
