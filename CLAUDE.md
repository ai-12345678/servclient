# CLAUDE.md

本文件是 servclient 项目的设计文档、使用说明与开发约定。修改代码前请先阅读「分层与目录」「设计」与「开发约定」。

---

## 1. 项目概述

servclient 是带**服务治理**能力的 Go 客户端 SDK，面向「转发用户请求到多个下游供应商（provider），供应商协议各不相同（HTTP 同步 / SSE / WebSocket）」的场景。

设计参考：brpc（实例熔断、自适应限流、backup request）、RAL（配置驱动的服务定义）、Hystrix / Sentinel（服务熔断、降级）、Envoy（panic 模式、最大剔除比例）。

**模块路径**：`github.com/ai-12345678/servclient`。如需更换仓库地址：

```bash
go mod edit -module <新路径>
grep -rl 'github.com/ai-12345678/servclient' --include=*.go . | xargs sed -i 's#github.com/ai-12345678/servclient#<新路径>#g'
```

**依赖**：`govern`、`httpc`、`router` 只依赖标准库；`ws` 依赖 `github.com/coder/websocket` v1.8.15（因此 go.mod 为 `go 1.23`）；`config` 依赖 `github.com/BurntSushi/toml` v1.6.0；`provider` 依赖 httpc / ws（用于错误分类）；`discovery` 只依赖标准库与 govern。

---

## 2. 分层与目录

```
          ┌──────────────────────────────────────────────────────────┐
 router   │ 选供应商（标签 / 健康 / 优先级 / 权重）、跨供应商切换、整体截止时间、 │
          │ 提交点（输出结果后不再切换）、ASR 音频重放、供应商级人工摘除            │
          └───────────────┬──────────────────────────────────────────┘
          ┌───────────────▼──────────────────────────────────────────┐
 provider │ 统一能力接口（ASR / TTS）、错误分类（可切换 / 不可切换）、健康检查    │
          │ 每个供应商一个适配器（业务代码），内部用 httpc / ws 做协议与格式转换   │
          └───────────────┬──────────────────────────────────────────┘
          ┌───────────────▼───────────────┐ ┌──────────────────────────┐
 sdk      │ httpc：HTTP / SSE / 流式 / 编解码 │ │ ws：WebSocket 会话          │
          └───────────────┬───────────────┘ └────────────┬─────────────┘
          ┌───────────────▼──────────────────────────────▼─────────────┐
          │ govern：协议无关的治理核心（Governor / Service / Lease）        │
          │ 实例与快照、负载均衡、实例 / 服务熔断、限流、人工摘除、开关、预算、   │
          │ 健康、统计、事件、Admin                                          │
          └──────────────────────────────────────────────────────────┘
```

依赖方向只能自上而下：`router → provider → httpc / ws → govern`。httpc 与 ws 平级、互不依赖；govern 不依赖任何协议包。
`discovery`（服务发现同步）与 httpc / ws 平级，只依赖 govern：把注册中心的实例列表通过 `Governor.SetInstances` 注入。

```
govern/      治理核心
  governor.go     Governor（注册表、人工操作、健康、统计）、Service 句柄、扩展点（RegisterFeature / RegisterStats）
  lease.go        Lease / Endpoint / CallInfo、服务级准入 admit、选实例 pick
  config.go       ServiceConfig 与默认值（实例、负载均衡、限流、熔断、保护、重试预算）
  cluster.go      实例集合（copy-on-write）、可用快照、人工摘除、panic 模式、动态实例更新（SetInstances / 骤降时保留实例 / 墓碑）
  instance.go     实例状态、有效权重（慢启动 / 排空）、EWMA、单调时钟
  breaker.go      实例级熔断（EMA + 指数隔离）、服务级熔断（三态）
  limiter.go      令牌桶、固定并发、自适应并发、重试预算
  limiter_custom.go  自定义限流 Limiter / LimiterFunc / NewKeyedLimiter
  balancer.go     P2C / 平滑 WRR / 加权随机 / RR、RetryAwareBalancer、PreferOtherTag
  feature.go      运行时开关（内置 + 扩展）
  admin.go        运维 HTTP 接口
  event.go / errors.go
httpc/       HTTP 客户端
  client.go       Client、请求主流程（Lease → 重试 / backup → 发送）、统计
  config.go       ServiceConfig（治理字段 + HTTP 字段）、超时 / 重试 / 降级配置
  alias.go        govern 类型 / 函数 / 错误 / 常量的别名（只用 HTTP 时只需导入 httpc）
  request.go      Request / Response
  degrade.go      降级触发（DegradeIf）与兜底链、stale cache（扩展能力 stale_cache）
  failure.go      FailureIf    retry.go  RetryIf / RespectRetryAfter    interceptor.go  拦截器
  stream.go       流式响应体、SSE 解析    stream_execute.go  ExecuteStream / StreamDecoder
  codec.go        Codec、Invoke / Call   execute.go  Encoder / Decoder / Execute / Degradable
ws/          WebSocket 客户端：config.go / client.go（建连、重试、降级、统计、事件）/ conn.go（会话）
discovery/   服务发现：discovery.go（Discovery 接口、Poll / DNS / File / Static、ParseInstances）、
             syncer.go（Syncer：防抖、SetInstances、Watch 重试、本地快照、状态、事件）
config/      TOML 配置加载：spec.go（文件结构）、config.go（LoadDir / LoadFile / Parse / Register / LoadAndRegister、fallback_service 解析）、
             registry.go（命名注册表 Registry / Default）、rules.go（声明式规则 failure_rules / retry.rules、路径过滤）
provider/    provider.go（Provider / ASR / TTS / Base / ServiceHealth）、errors.go（Class / Error / Classify）
router/      router.go（Router[P] / Route / Selector / Attempt / 统计 / 事件）、forward.go（ForwardASR / ForwardTTS）
docs/        call-chain.md（HTTP 调用链路逐层说明；修改 httpc 主流程 / govern 准入顺序时同步更新）
examples/    demo（基础演示）、full（全策略自校验，101 项）、router（三层架构端到端，9 项；adapters.go 是适配器模板）、
             config（目录加载 TOML；services/ 为示例，template.toml.example 为全部配置项的模板）
```

---

## 3. 设计

### 3.1 原则

1. **治理在客户端本地决策**，不依赖中心节点做实时判断。
2. **治理本身不能成为故障源**：最大摘除比例、panic 模式、摘除 TTL、重试预算、router 的健康降序（不健康的排最后而不是直接丢弃），层层兜底。
3. **状态位相互独立**：人工摘除、熔断隔离、权重互不覆盖。
4. **热路径无锁**：选实例只读 atomic 快照；状态变化只打 dirty 标记，惰性重建，无后台协程。
5. **单调时钟**：治理时间判断一律用 `monoNow()`。
6. **一个服务一份治理状态**：同一服务可同时被 HTTP 与 WS 使用，摘除、熔断、开关、统计对所有协议同时生效。
7. **重试分层、不叠加**：SDK 只在供应商内部换实例（建议 MaxAttempts=2），router 只在供应商之间切换（建议 2~3），并共享整体截止时间与重试预算。

### 3.2 govern：治理核心

**Governor / Service**：`govern.New(Options{OnEvent})` 创建注册表；`Register(ServiceConfig)` 返回 `*Service` 句柄。人工操作、开关、统计、健康、Admin 都在 Governor 上按服务名调用。

**Lease（所有协议的统一入口）**：
- `svc.Acquire(ctx, LeaseOptions{Call: &CallInfo{...}})`：手动降级 → QPS → 自定义限流 → 并发 → 服务熔断。拒绝时返回 `ErrManualDegrade / ErrRateLimited / ErrConcurrencyLimited / ErrServiceBreakerOpen`，不做降级兜底（协议层处理）。
- `lease.Pick()`：从可用快照选实例（避开本 Lease 已选实例；`RetryAwareBalancer` 自行决定）并占用实例并发名额 → `*Endpoint`；`ErrInstanceOverloaded` 可再 Pick；`ErrNoAvailableInstance` 计入 NoInstance。
- `ep.Record(latency, failed)` 反馈实例熔断与 P2C；`ep.Release()` 归还实例名额（幂等）。
- `lease.AllowRetry()`：retry 开关 + 重试预算。
- 结束（只有第一次生效）：`Complete(latency, failed)`（短请求：作为自适应限流样本，并按 SlowCallThreshold 判定慢调用）、`Done(failed)`（长会话 / 流式：不提供样本）、`Cancel()`（调用方取消：不计入）。
- 并发名额在结束时才归还，因此对长连接 MaxConcurrency / InstanceMaxConcurrency 即「最大并发会话数」，QPS 即「建连速率」。
- `CallInfo{Service, Protocol, Method, Path, Header, LimitKey, HashKey}` 是协议无关的调用描述，供负载均衡与自定义限流读取。

**实例状态**（优先级）：`disabled / draining`（人工摘除）> `isolated`（熔断）> `zero_weight` > `available`。有效权重 = 配置权重 × 慢启动系数（恢复后 Warmup 内 10%→100%，默认 60s）× 排空系数。

**可用快照**（`cluster.rebuild`）：healthy = available + draining；eligible = healthy + isolated（权重 > 0）；healthy < PanicThreshold × eligible → panic，快照取 eligible（仍尊重人工摘除）；nextCheck = 最近的隔离 / TTL / 排空到期；事件在释放锁后发送。

**动态实例**（`Governor.SetInstances(service, list) (UpdateResult, error)`，服务发现 / 代码 / Admin 共用）：
- 按 addr 增量合并：已有实例保留熔断、人工摘除、统计；推送的权重与上次推送相同时不覆盖人工调权（`cfgWeight`）；新增实例按 Warmup 慢启动（`SkipWarmup` 关闭）。成员表 copy-on-write，选实例无锁。
- 被移除的实例进入墓碑（`Tombstone` 默认 5m），期间重新出现恢复原状态；被移除实例上的在途调用正常结束。
- **只保护删除**（`InstanceUpdateConfig`）：新增实例与权重 / 标签变化总是立即生效（滚动 / 蓝绿发布时新实例立即接流量）。推送列表的数量相对基准 `stable`（最近一次正常列表的实例数，不含保留实例）骤降——空列表、低于 `MinInstances`（默认 1，且比基准少）、`< 基准 × (1 - MaxShrinkRatio)`（默认 0.5）——时，消失的实例进入 `retain` 暂时保留，继续参与负载均衡（真正下线的由熔断隔离）。
- 保留实例**各自计时**：从消失起 `ShrinkConfirm`（默认 60s）后删除，后续推送不重新计时（注册中心持续变化也不会无限保留）；推送恢复到正常规模时立即删除全部保留实例并以该规模为新基准；保留实例全部到期后以当前推送规模为新基准；空列表期间不计时（`AllowEmpty` 放开），之后出现非空列表时才开始计时。人工：`RemoveRetainedInstances`（立即删除）、`KeepRetainedInstances`（不再自动删除，直到下一次正常更新）。
- `UpdateResult{Added, Removed, Updated, Retained, Reason, RemoveAt}`；`ServiceConfig.DynamicInstances` 允许注册时实例为空；统计含 `InstancesUpdatedAt`、`RetainedInstances`；事件 `instances_updated / instances_retained`。

**人工摘除**：单实例 / 按标签；`ModeHard` 立即、`ModeDrain` 权重线性降到 0（RR 忽略权重）；TTL 默认 24h（负数永不过期）；摘除后「摘除 + 隔离」> MaxOffRatio（默认 0.5）→ `ErrOffRatioExceeded`，`Force` 绕过；恢复后慢启动；只影响新调用。

**熔断**：
- 实例级：连续失败 N 次 / 短窗口 EMA / 长窗口 EMA 任一超阈值 → 隔离；隔离时长 500ms 起、短期再隔离翻倍、上限 30s；隔离期间结果不计入；到期后慢启动 + 再失败翻倍实现「半开」。
- 服务级：滑动窗口；`total ≥ MinRequests && 错误率 ≥ ErrRate` → Open → OpenDuration 后 HalfOpen → 探测全部成功 Closed、任一失败 Open；探测资格随 Lease 带回；慢调用仅对 `Complete` 生效。
- 「失败」由协议层判定后通过 `ep.Record` / `lease.Complete/Done` 上报（HTTP 见 FailureIf，WS 见 3.4）。

**限流**：QPS 令牌桶（不排队）；固定并发；自适应并发（`limit = maxQPS × ((2+α) × noLoadLatency − avgLatency)`，失败率 > 10% 额外收缩，定期减半重测空载延迟）；实例并发；**自定义** `RateLimit.Custom []Limiter`（`Acquire(ctx, *CallInfo) (release, err)`，按顺序执行，拒绝包装为 `ErrRateLimited`，release 在调用结束时调用；内置 `NewKeyedLimiter` 按 key 分桶 + `WithKeyRate` + `WithMaxKeys`）。全部是**进程内**计数。

**负载均衡**：`NewP2C()`（默认，`(EWMA+1ms) × (在途+1) / 有效权重`，失败样本惩罚）、`NewWeightedRoundRobin()`、`NewWeightedRandom()`、`NewRoundRobin()`；`Balancer.Pick(candidates, *CallInfo)`；`RetryAwareBalancer.PickWithInfo(candidates, PickInfo{Attempt, Tried, Call})` 拿到未过滤的候选；`PreferOtherTag(tag, inner)` 重试优先换标签（如机房）。

**运行时开关**（`SetFeature` / `Features` / `CheckFeatures`）：内置 `instance_breaker`、`service_breaker`、`rate_limit`、`concurrency_limit`、`instance_concurrency`、`retry`、`degrade`、`custom_limit`；协议客户端可用 `Service.RegisterFeature` 注册扩展能力（如 httpc 的 `stale_cache`），统一纳入开关、查询、Admin。打开缺参数的能力 → `ErrFeatureNotConfigured`；关闭熔断清除熔断状态。调用开始时只读一次开关，保证获取与归还一致。

**健康**：`Health{Total, Available, PanicMode, BreakerOpen, ManualDegrade}`，`Healthy()` = 有可用实例且未 panic、未熔断、未手动降级。供 provider / router 使用。

**统计 / 事件 / Admin**：`ServiceStats`（请求、成功、失败、限流、熔断拒绝、无实例、熔断状态、并发、panic、开关、实例明细、`Extensions` 中各协议的统计）；事件 `instance_isolated / recovered / disabled / enabled`、`weight_changed`、`panic_mode_on/off`、`breaker_state_change`、`degrade_switch`、`feature_switch`、`instances_updated / instances_retained`；`AdminHandler()` 提供查询、摘除、权重、降级、开关、实例列表（`POST /services/{svc}/instances`、`.../instances/retained/remove|keep`）接口（批量开关全有或全无；错误码 400 / 404 / 409）。

### 3.3 httpc：HTTP 客户端

**注册**：`httpc.ServiceConfig` 含治理字段 + HTTP 字段；`Register` 把治理部分注册到 Governor（`core()`）。若服务已注册且 `Instances` 非空 → `ErrServiceExists`；Instances 留空则只附加 HTTP 配置。`Options.Governor` 为 nil 时内部创建（使用 `Options.OnEvent`）；`client.Governor()` 取出供 ws / Admin 使用。`Unregister` 会同时从 Governor 注销。

**请求链路**（`service.do`）：
```
调用级拦截器（Options.Interceptors → ServiceConfig.Interceptors）
 └ Acquire（手动降级 → 限流 → 熔断；被拒 → 降级兜底或返回错误）
   └ invoke：重试 / backup（总超时、lease.AllowRetry、退避、lease.Pick 避开已试实例）
     └ 尝试级拦截器（req 副本）→ 发送（单次超时）→ FailureIf → ep.Record
 └ 结束：短请求 lease.Complete(latency, failed)；流式 lease.Done 挂到流结束；调用方取消 lease.Cancel
 └ 失败：命中触发条件 → 兜底链
```

**超时**：服务 `Timeout{Total, Attempt}`；请求 `Timeout`（0 服务配置 / >0 覆盖 / <0 不限）、`AttemptTimeout`（流式时为首包超时；只设置 Timeout 的非流式请求，单次等于总超时）。

**重试**：只对幂等方法（`Idempotent` / `RetryNonIdempotent` 放开，`NoRetry` 关闭，`BodyReader` 强制不重试）；连接错误、单次超时、`ErrInstanceOverloaded`、`RetryOnStatus`（默认 502/503/504）；`RetryIf`（服务 / 请求级三态，可按响应体，不影响熔断）；`MaxAttempts`（请求级覆盖）；`BackoffFunc`（负数用内置，内置 `RespectRetryAfter`）；`BackupDelay` 对冲。预算在 govern（`Retry.BudgetRatio/BudgetBurst` 注册为服务的 RetryBudget）。

**失败判定**：网络错误、超时、`IsFailureStatus`（默认 ≥500）；`FailureIf`（服务 / 请求级三态）作用于实例熔断、服务熔断、自适应样本、统计、降级（cause 为 `*StatusError` 或 `*FailureError`），不影响重试与 Do 返回值。

**降级**：手动（Acquire 返回 ErrManualDegrade → 强制兜底，无兜底返回该错误）；自动（`degrade` 开关 + `DegradeIf` 三态 + `Triggers` 位掩码，默认限流 / 熔断 / 无实例 / 超时 / 错误，`TriggerAll` 含失败响应）。兜底链：`Request.Fallback`（含响应类型 `Degradable.Degrade`）→ 服务 `Fallback` → stale cache（GET/HEAD，`stale_cache` 扩展开关）→ `Static` → 原始错误。

**流式**：`Request.Stream`（首包前可重试、不发 backup；资源经 `streamBody.onClose` 后进先出释放：实例名额 → attempt ctx → invoke ctx → 总超时 ctx → Lease.Done）；`IdleTimeout`；`BodyReader` 流式上传；`NewSSEReader`。

**接口式调用**：`Invoke / Call[T]`（Codec 编解码，非 2xx → StatusError）；`Execute(svc, Encoder, Decoder)`（治理失败不调 Decode，任何 HTTP 响应交给 Decode）；`ExecuteStream(svc, Encoder, StreamDecoder)`（SSE / 按行 / 原始块自动拆帧，`OnOpen` / `StreamFormat` 可选，`ErrStopStream` 提前结束，返回前总会关闭流；可复用 `FrameFunc` / `JSONFrames[T]` / `WriteFrames`）。`Degradable` 对 Execute / ExecuteStream 生效。

**统计**：`httpc.ServiceStats` 嵌入 `govern.ServiceStats` + `Degraded / Retries / Backups`；同样以 `Extensions["http"]` 出现在 Governor 统计与 Admin 中。

### 3.4 ws：WebSocket 客户端

`ws.New(gov, Options)`；`Register(ws.Config{Service, ...})` 要求服务已在 Governor 注册，并把会话统计注册为 `Extensions["ws"]`。治理粒度是**会话**：
- 建连：`Acquire` → `Pick` → `BeforeDial` → 握手（超时）→ 失败按 MaxAttempts / 退避 / `AllowRetry` 换实例（网络错误、超时、429/502/503/504 可重试；4xx 不重试且不计入熔断）→ 全部失败调用 `Fallback`（degrade 开关控制，手动降级始终生效）。
- 实例健康：握手失败立即 `Record(failed)`；握手成功**不立即上报**，连接结束时按结束方式上报一次（带握手耗时），避免握手成功把「连续失败」清零。
- 会话：IdleTimeout、FirstMessageTimeout、WriteTimeout（同步写即背压）、MaxMessageSize、MaxDuration；心跳依赖持续 Read。
- 失败：code -1（网络 / 无关闭帧）、心跳 / 空闲 / 首包 / 写超时、`IsFailureClose`（默认 1011/1013/1014）。重连：-1、超时、1001/1011/1012/1013/1014；仅设置 `OnReconnect` 时，`rmu` 串行 + 代数 gen 判断，回调内用 hookCtx 写入；最多 `MaxReconnects`；会话中途不做透明重放。
- 调用方 ctx 取消 / 到期：coder/websocket 会关闭连接，会话结束且不计入熔断（不要用短的单次 ctx 做超时，用 IdleTimeout）。
- 结束统一走 `finish`（只执行一次）：停心跳与定时器、关闭连接、归还实例名额、`lease.Done/Cancel`、记录关闭码。
- 错误：`ErrIdleTimeout / ErrFirstMessageTimeout / ErrPingTimeout / ErrWriteTimeout`（满足 `errors.Is(err, context.DeadlineExceeded)`）、`ErrMaxDuration`、`ErrClosed`、`*DialError`；`IsNormalClose`、`CloseStatus`。

### 3.5 provider：适配层

- 能力接口：`ASR.StartASR(ctx, ASRConfig) (ASRSession, error)`，`ASRSession{SendAudio, CloseSend, Recv(io.EOF 结束), Close}`（发送与接收并发调用）；`TTS.Synthesize(ctx, TTSRequest) (AudioStream, error)`。新能力按同样方式加接口。
- 适配器（业务代码）：嵌入 `provider.Base{ProviderName, Health}`，`Health` 通常用 `ServiceHealth(gov, services...)`；内部用 httpc / ws 实现协议与格式转换，把厂商错误码映射为 `provider.Failover(...)` / `provider.Fatal(...)`。三种协议的参考实现见 `examples/router/adapters.go`。
- `Classify(err)`：`*Error` 优先；Canceled；SDK 快速失败（`govern.IsFastFail`）与超时 → Failover；HTTP 5xx / 429 / 408 → Failover，其它 4xx → Fatal；`FailureError` → Failover；Codec marshal → Fatal、unmarshal → Failover；`ws.DialError` 网络 / 429 / 5xx → Failover，4xx → Fatal；WS 关闭码 1003/1007/1008/1009 → Fatal；其它 → Failover。

### 3.6 router：路由层

- `router.New[P](Options{MaxAttempts(默认 2), Timeout, Classify, IgnoreHealth, OnEvent}, Route[P]{Provider, Priority, Weight, Labels}...)`。
- 排序：已启用且满足 `Selector`（`Label(k, v)` 支持逗号分隔多值、`All(...)` 组合）→ 健康优先（不健康的排最后）→ Priority 升序 → 同优先级按权重随机（Efraimidis-Spirakis）。`Order(sel)` 可查看顺序。
- `Do(ctx, sel, fn(ctx, p, *Attempt) error)`：`Timeout` 覆盖所有尝试；`ClassFailover` 才切换；`Attempt.Commit()` 后不再切换；全部失败返回 `*ExhaustedError`（`Unwrap() []error`）；无候选 `ErrNoProvider`。
- `ForwardASR`：音频经 `audioLog` 记录，每次尝试从头重放；首个结果交给 emit 即提交；已收音频超过 `MaxReplayBytes`（默认 1MB）仍未出结果也提交；提交后裁剪已发送音频。返回后不再读取 audio。`ForwardTTS`：首段音频前可切换。
- 运维：`SetEnabled(name, on)` 供应商级人工摘除；`Stats()` 各供应商尝试 / 成功 / 失败 / 切换次数；事件 `router_failover / exhausted / disabled / enabled`。

### 3.7 config：TOML 配置

- 约定：**一个 .toml 文件对应一个服务**；`LoadDir(dir)` 加载目录下全部 `*.toml`（不递归、按文件名排序），服务名重复报错。服务名取 `name`，未写时取文件名。
- 文件结构：顶层治理配置（`scheme`、`[[instances]]`、`[balancer]`、`[rate_limit]`（含 `[rate_limit.adaptive]`、`[[rate_limit.keyed]]`）、`[instance_breaker]`、`[service_breaker]`（出现即启用）、`[protection]`、`[retry_budget]`）+ `[http]`（含 `retry` / `degrade` / `degrade.static`）+ `[ws]`（含 `dial` / `read` / `write` / `keepalive` / `session`）。全部配置项见 `examples/config/template.toml.example`。
- 协议：`protocols = ["http", "ws"]` 显式指定；不写时有 `[ws]` 段启用 ws，没有 `[ws]` 段或有 `[http]` 段启用 http。
- 时长写字符串（`"500ms"`、`"3s"`），负数表示关闭；**未知配置项（拼写错误）报错并指出键名**；`Options.ExpandEnv` 替换 `${VAR}`（未设置的变量报错）。
- 映射：顶层 → `Service.Core`（`govern.ServiceConfig`，治理配置的唯一来源）；`[http]` → `Service.HTTP`（注册时用 Core 覆盖其治理字段）；`[ws]` → `Service.WS`。`[[rate_limit.keyed]]` 生成 `NewKeyedLimiter`（key：`limit_key` / `path` / `method` / `header:<名称>`，`overrides` 为特定 key 的速率）；`failure_status_min` / `failure_status_codes` 生成 IsFailureStatus；`respect_retry_after` 生成 BackoffFunc；`failure_close_codes` 生成 IsFailureClose。
- **函数类能力**（命名注册表 `Registry`，`Options.Registry` 为 nil 时用 `config.Default`）：代码中注册、TOML 中按名字引用，未注册的名字加载时报错并列出可用名字。

  | 注册方法 | TOML 引用 |
  |---|---|
  | `FailureIf` | `[http] failure_if = "name"` |
  | `Interceptor` | `[http] interceptors = [...]` / `attempt_interceptors = [...]` |
  | `Codec` | `[http] codec = "name"`（内置 json / xml / form / raw 之外） |
  | `RetryIf` / `Backoff` | `[http.retry] retry_if = "name"` / `backoff_func = "name"`（与 respect_retry_after 互斥） |
  | `DegradeIf` / `Fallback` | `[http.degrade] degrade_if = "name"` / `fallback = "name"` |
  | `Limiter`（工厂） | `[rate_limit] limiters = [...]`（在 keyed 之后执行；工厂返回同一实例即多服务共享额度） |
  | `Balancer`（工厂） | `[balancer] type = "name"`（内置类型之外） |
  | `BeforeDial` | `[ws] before_dial = [...]`（按顺序执行） |
  | `WSFallback` | `[ws] fallback = "name"` |
- **声明式能力**（无需代码）：
  - `[[http.failure_rules]]` / `[[http.retry.rules]]`：条件 `status`、`json_field`（点号路径，支持数组下标）+ `equals`、`body_contains`、`header` + `header_equals`，全部满足即命中；`decision = yes / no`；按顺序第一条命中生效；只作用于收到 HTTP 响应的情况；规则优先，未命中再调用命名函数，最后内置规则。
  - `[http.degrade] skip_paths` / `only_paths`：路径前缀过滤（skip 优先），再交给 `degrade_if`，最后按 triggers。
  - `fallback_service`（`[http.degrade]` / `[ws]`）：降级到另一个服务（HTTP 复制请求转发，WS 用同样的 DialRequest 建连）；与同处的 `fallback` 互斥；Register 校验目标存在（本批加载或已注册）且协议匹配，检测循环引用，不能指向自己。
- 服务发现：顶层 `discovery = "名字://target"`（Registry 查找，内置 `dns` 30s / `file` 5s，`Registry.Discovery` 注册其它注册中心），自动设置 `DynamicInstances`，`[[instances]]` 可省略（写了作为初始列表）；`dynamic_instances = true` 只允许空实例（代码 / Admin 注入）；`[instance_update]` 映射 `InstanceUpdateConfig`。注册时需 `Targets.Syncer`（同一 Governor，调用方 `Run`），在注册前统一校验。
- `Options.Customize(*Service)` 仍可用于在注册前用代码补充 / 覆盖任何配置。
- `Register(svcs, Targets{HTTP, WS, Governor, Syncer})`：先整体校验（启用了 http / ws 却没给对应客户端、客户端 Governor 不一致、有 discovery 却没给 Syncer / Syncer 的 Governor 不一致 / 已添加）再注册，最后把有 discovery 的服务加入 Syncer，避免部分注册；有 HTTP 的服务经 `httpc.Register`，只有 WS 的服务经 `Governor.Register`，再 `ws.Register`。

### 3.8 discovery：服务发现

- `Discovery.Watch(ctx, target) (<-chan []govern.InstanceConfig, error)`：首次及每次变化推送**完整**列表；ctx 取消时关闭通道；取不到数据时静默（不要用空列表表示出错）。
- 内置：`Poll(interval, QueryFunc, onError)`（只有查询接口的注册中心：周期查询，列表变化才推送，出错保持上次结果）、`DNS(interval)` / `DNSWith(resolver, interval)`（target `host:port`，每个 IP 一个实例）、`File(interval)`（JSON：字符串或 `{addr, weight, tags}` 数组，或 `{"instances": [...]}`）、`Static(...)`。
- `Syncer`：`NewSyncer(gov, SyncOptions{Debounce 1s, MaxDelay 5s, RetryInterval 5s, SnapshotDir, OnEvent})`；`Add(service, d, target)`（服务须已注册；Run 前后均可）、`Remove`、`Run(ctx)`（阻塞，同时只能一个）、`Status()`。
  - 每个服务收到的第一份列表立即提交，之后防抖（持续变化时至少每 MaxDelay 提交一次）；骤降保护由 govern 负责；只有可信的列表（非空、没有触发保留）才写快照。
  - Watch 出错或通道关闭 → `discovery_error` 事件，RetryInterval 后重新 Watch。
  - 快照：列表生效后写 `<SnapshotDir>/<url.PathEscape(service)>.json`（tmp + rename，空列表不写）；`Add` 时服务没有实例则用快照初始化（`discovery_snapshot_loaded`）。
- 事件：`discovery_update / discovery_error / discovery_snapshot_loaded`（`govern.Event`）。

---

## 4. 使用

### 4.1 只用 HTTP

```go
client := httpc.New(httpc.Options{OnEvent: func(e httpc.Event) { log.Println(e) }}) // 一个进程一个
defer client.Close()
client.Register(httpc.ServiceConfig{
    Name:      "user-svc",
    Instances: []httpc.InstanceConfig{{Addr: "10.0.0.1:8080"}, {Addr: "10.0.0.2:8080"}},
    Timeout:   httpc.TimeoutConfig{Total: time.Second},
    Retry:     httpc.RetryConfig{MaxAttempts: 2},
    RateLimit: httpc.RateLimitConfig{QPS: 5000},
    Degrade:   &httpc.DegradeConfig{StaleCacheTTL: time.Minute},
})
resp, err := client.Get(ctx, "user-svc", "/users?id=1")
var out QueryResp
_, err = client.Execute(ctx, "user-svc", &QueryReq{A: 123, B: "123"}, &out)
go http.ListenAndServe("127.0.0.1:9090", client.AdminHandler())
```

### 4.2 HTTP + WebSocket 共用治理

```go
hc := httpc.New(httpc.Options{})
gov := hc.Governor()
gov.Register(govern.ServiceConfig{Name: "asr", Instances: ..., RateLimit: govern.RateLimitConfig{MaxConcurrency: 500}})
hc.Register(httpc.ServiceConfig{Name: "asr", Timeout: ...}) // Instances 留空：附加 HTTP 配置
wc := ws.New(gov, ws.Options{})
wc.Register(ws.Config{Service: "asr", Path: "/v1/asr", KeepAlive: ws.KeepAliveConfig{Interval: 15 * time.Second}})
conn, err := wc.Dial(ctx, "asr", &ws.DialRequest{OnReconnect: resend})
```

### 4.3 router → provider → sdk

```go
// provider 层：每家一个适配器（见 examples/router/adapters.go）
vA := &WSVendor{Base: provider.Base{ProviderName: "vendor-a", Health: provider.ServiceHealth(gov, "asr-vendor-a")}, WS: wc, Service: "asr-vendor-a"}
vB := &SSEVendor{Base: provider.Base{ProviderName: "vendor-b", Health: provider.ServiceHealth(gov, "asr-vendor-b")}, HTTP: hc, Service: "asr-vendor-b"}

// router 层
r, _ := router.New[provider.ASR](router.Options{MaxAttempts: 2, Timeout: 30 * time.Second},
    router.Route[provider.ASR]{Provider: vA, Priority: 0, Labels: map[string]string{"lang": "zh"}},
    router.Route[provider.ASR]{Provider: vB, Priority: 1, Labels: map[string]string{"lang": "zh,en"}},
)
err := router.ForwardASR(ctx, r, router.Label("lang", "zh"),
    provider.ASRConfig{Language: "zh", SampleRate: 16000, Tenant: tenant},
    audioCh, router.ASROptions{MaxReplayBytes: 1 << 20},
    func(res *provider.ASRResult) error { return sendToUser(res) })
```

### 4.4 从 TOML 目录加载

```go
hc := httpc.New(httpc.Options{})
wc := ws.New(hc.Governor(), ws.Options{})
svcs, err := config.LoadAndRegister("./conf/services", config.Targets{HTTP: hc, WS: wc}, config.Options{
    ExpandEnv: true,
    Customize: func(s *config.Service) error { // 补充 TOML 无法表达的能力
        if s.Name == "user-svc" {
            s.HTTP.FailureIf = bizFailure
        }
        return nil
    },
})
```

```toml
# conf/services/asr-vendor-a.toml
scheme = "https"
[[instances]]
addr = "asr-a-1.internal:443"
[rate_limit]
max_concurrency = 500
[ws]
path = "/v1/asr"
[ws.read]
idle_timeout = "30s"
```

### 4.5 服务发现

```go
hc := httpc.New(httpc.Options{})
syncer := discovery.NewSyncer(hc.Governor(), discovery.SyncOptions{SnapshotDir: "/var/lib/app/discovery"})
// 代码方式：DynamicInstances 允许初始为空
hc.Register(httpc.ServiceConfig{Name: "geo", DynamicInstances: true})
syncer.Add("geo", discovery.DNS(30*time.Second), "geo.internal:8080")
// 自研注册中心：只需一个查询函数
syncer.Add("asr", discovery.Poll(10*time.Second, queryNacos, nil), "public/asr")
// TOML 方式：discovery = "dns://geo.internal:8080"，注册时 config.Targets{HTTP: hc, Syncer: syncer}
go syncer.Run(ctx)
```

### 4.6 主要默认值

| 配置 | 默认 | 关闭方式 |
|---|---|---|
| govern.RateLimit | 不限 | 配置 QPS / MaxConcurrency / Adaptive / InstanceMaxConcurrency / Custom 才启用 |
| AdaptiveConfig | Initial 40，Min 10，Max 2000，α 0.3，窗口 1s，≥50 样本，30s 重测 | — |
| InstanceBreaker | 连续 5 次；短窗口 50@50%；长窗口 500@20%；隔离 500ms~30s | `Disabled`；单项设负数 |
| ServiceBreaker | nil（关闭）；启用后 10s/10 桶、≥20、50%、Open 5s、半开 3 | 传 nil |
| Protection | MaxOffRatio 0.5，PanicThreshold 0.3，Warmup 60s，摘除 TTL 24h | 各项设负数 |
| RetryBudget | Ratio 0.1，Burst 20 | Ratio < 0 |
| httpc.Timeout | Total 3s，Attempt = Total | — |
| httpc.Retry | MaxAttempts 2；502/503/504；Backoff 10~200ms | `MaxAttempts: 1` |
| httpc.Degrade | nil（默认触发条件，无服务级兜底）；缓存 1024 条 | 关闭 degrade 开关 |
| httpc 其它 | Scheme http，权重 100，MaxResponseBytes 32MB，失败 ≥500，Codec JSON | — |
| InstanceUpdate | 新增立即生效（慢启动）；骤降（< 基准 50%）或空列表时消失的实例保留，各自 60s 后删除，空列表不计时；MinInstances 1；Tombstone 5m | 各项设负数；`AllowEmpty`；`SkipWarmup` |
| discovery.Syncer | Debounce 1s，MaxDelay 5s，RetryInterval 5s；DNS 30s，File 5s，Poll 10s | Debounce < 0 |
| ws.Dial | 握手 3s，MaxAttempts 2，退避 50ms~1s，重试 429/502/503/504 | `MaxAttempts: 1` |
| ws 会话 | MaxMessageSize 1MB，写超时 5s，心跳 15s / 5s，CloseTimeout 3s，MaxReconnects 3 | 心跳 Interval < 0 |
| router | MaxAttempts 2，Weight 1，Priority 0；ForwardASR MaxReplayBytes 1MB | — |

---

## 5. 开发约定

### 5.1 环境与命令

Go 工具链在 `~/sdk/go1.27.4`（未加入全局 PATH）：

```bash
export PATH=$HOME/sdk/go1.27.4/bin:$PATH
gofmt -l .                 # 必须无输出
go vet ./...
go test -count=1 ./...     # 全部测试约 7s
go test -count=10 ./ws ./router   # 修改并发 / 时序逻辑后检查稳定性
go test -cover ./...       # govern ~87%，discovery ~89%，httpc ~89%，ws ~87%，provider ~91%，router ~89%，config ~92%
go run ./examples/full     # 全策略自校验（101 项，失败退出码 1）
go run ./examples/router   # 三层架构端到端（9 项）
go run ./examples/config   # 从目录加载 TOML 并注册（含 geo-svc 的 DNS 服务发现）
```

首次构建需下载 `github.com/coder/websocket`、`github.com/BurntSushi/toml`。`-race` 需要 cgo + gcc，当前机器没有 gcc，有条件时应补跑。

### 5.2 代码约定

- **依赖方向**：`router → provider → httpc / ws → govern`；`discovery → govern`（不得导入协议包）；`config` 位于 httpc / ws 之上，只负责「TOML → 配置 → 注册」，不得被 SDK 包导入。govern 不得导入任何协议包；httpc 与 ws 互不导入；第三方依赖只允许出现在 ws、config（以及未来的协议 / 工具子包）。
- 新增配置项时同步支持 TOML：在 `config/spec.go` 加字段（`toml` 标签用 snake_case，时长用 `*Duration`），在 `config/config.go` 的 build 中映射，并更新 `examples/config/template.toml.example`：**每个配置项（含注释掉的示例）都必须有注释**，写明含义、默认值、单位 / 可选值、与其它项的关系。`TestExampleFilesAreValid` 校验模板可加载；`TestTemplateFullyCommentedAndValid` 校验每个配置项都有注释，且把注释掉的示例全部取消注释后仍是合法配置。
- 协议包只能通过 govern 的公开 API（`Service.Acquire` / `Lease` / `Endpoint` / `Enabled` / `ManualDegraded` / `Scheme` / `RegisterFeature` / `RegisterStats` / `Health`）使用治理能力；需要新能力时先扩展 govern 的公开 API，不要开后门。
- 新增治理能力：在 govern 的 `switches` / `BuiltinFeatures` / `featureOn` / `featureConfigured` / `SetFeature` 中处理，并在 `admit` 或调用开始时只读取一次开关。协议特有的能力用 `RegisterFeature` 注册为扩展能力。
- 新增 govern 配置项：在 `govern/config.go` 的 `normalize()` 填默认值；若 HTTP 用户需要，在 `httpc.ServiceConfig` 增加同名字段并在 `core()` 中映射；在 `httpc/alias.go` 补别名；在 config 包支持 TOML；同步更新本文件 4.5 与 README。
- 实例列表只能经 `cluster.setInstances / applyLocked` 修改（copy-on-write 替换 `mem`），遍历实例用 `cluster.all()`；保留实例的定时器用代数 `retGen` 防止过期回调生效；`reported`（最近推送）+ `retain` 合并后经 `applyLocked` 生效。
- 治理时间一律用 `monoNow()`；事件在释放锁后发送；锁顺序 `cluster.mu → instanceBreaker.mu`；`ManualOffInfo` 写入后不可修改。
- 每个 Lease 必须且只能以 `Complete` / `Done` / `Cancel` 之一结束；每个 Endpoint 必须 `Release`。httpc 流式资源只能通过 `streamBody.onClose` 移交；丢弃 Response 的路径先 `resp.Close()`；`Response.clone()` 必须清空 Stream。ws 的资源只能在 `finish` 中释放。
- provider 适配器负责把厂商错误码映射为 `provider.Failover / Fatal`；router 不解析任何协议细节。

### 5.3 测试约定

- `govern/`：`unit_test.go`（熔断器、限流器、均衡器、权重，伪造时间，不 sleep）、`lease_test.go`（Lease 生命周期、准入拒绝、慢调用、预算与开关、自定义限流、key 淘汰、人工操作与健康、扩展能力与统计、PreferOtherTag）、`admin_test.go`。不需要真实下游，实例地址可以是任意字符串。
- `httpc/`：基于 `httptest` 的集成测试（`client_test.go` 中的 `backend` / `deadAddr` / `newTestClient`，默认关闭慢启动）。覆盖治理、超时、重试、降级、流式、编解码、接口式调用、拦截器、FailureIf / RetryIf / DegradeIf、自定义限流、开关、Admin。
- `ws/`：用 `websocket.Accept` 搭建可控下游。统计会话分布时以客户端 `conn.Instance()` 为准（服务端计数在 Accept 之后才递增，与 Dial 返回存在竞态）。
- `config/`：`config_test.go`（完整字段映射、协议判定、各类错误、Customize、端到端、示例与模板始终有效）、`registry_test.go`（全部命名引用、未注册名字的报错、互斥与自引用、JSON 字段提取、规则判定、路径过滤、端到端：failure_rules 触发熔断 / retry.rules 换实例 / fallback_service 降级 / ws before_dial + fallback_service、目标校验与循环检测）。
- `govern/instances_test.go`：增量合并保留状态、墓碑与权重、缩容保护延迟确认 / 抖动恢复 / 蓝绿 / 空列表 / min_instances、单实例快速生效、最新列表替换并重新计时、MaxHold、并发 Pick、Admin 接口。
- `discovery/`：fake Discovery（可推送 / 关闭 / 失败）覆盖首次立即提交、防抖与 MaxDelay、缩容暂缓、Watch 重试、快照写入与启动加载、运行中 Add / Remove；File / DNS / Poll；`config/discovery_test.go` 覆盖 TOML 映射、错误、注册前校验与端到端。
- `provider/`：Classify 全分支、ServiceHealth。`router/`：内存中的 fake 供应商，覆盖排序、切换、提交点、整体截止时间、ASR 重放与上限、TTS。
- 涉及时间的测试留足余量（几十毫秒级时长，断言阈值放宽到数百毫秒）。

### 5.4 已知限制 / 后续可扩展

- 无一致性哈希均衡器（可基于 `CallInfo.HashKey` 实现 `Balancer`）；无主动健康检查。
- 内置服务发现只有 DNS / File / Poll；Nacos / Consul / etcd 等由业务实现 `Discovery`（或 `QueryFunc`），不引入其 SDK 依赖。保留实例的流量不降权（依赖熔断隔离真正下线的实例）。
- 运行时不能修改治理参数（只能开关）；需要 `Unregister` + `Register`（丢失统计）。
- 限流均为进程内计数，全局限流用 `Limiter` 接入外部服务。
- httpc 非流式响应全量读入内存；流式响应中途断流不计入实例熔断。
- ws 会话中途不做透明重放（OnReconnect 由业务决定）；心跳依赖持续 Read；未暴露压缩配置。
- router 的 ForwardASR 在提交后不再切换；TTS 切换只在首段音频前。
- provider 目前定义了 ASR / TTS 两种能力；新增能力（如翻译、大模型）按同样方式加接口，router 用泛型直接复用。
