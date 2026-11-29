# servclient

带服务治理能力的 Go 客户端 SDK：把用户请求转发到多个下游供应商（HTTP 同步 / SSE / WebSocket），
提供 router → provider → sdk 三层能力。设计参考 brpc、RAL、Hystrix / Sentinel、Envoy。

模块路径：`github.com/ai-12345678/servclient`。实例列表可以静态配置，也可以由服务发现（DNS / 文件 / 任意注册中心）或代码在运行时注入。

## 分层

| 包 | 职责 |
|---|---|
| `router` | 在多个供应商之间选择与切换：标签 / 健康 / 优先级 / 权重、按错误类别切换、整体截止时间、提交点（输出结果后不再切换）、ASR 音频重放（`ForwardASR`）、TTS 转发（`ForwardTTS`）、供应商级人工摘除与统计 |
| `provider` | 统一能力接口（`ASR` / `TTS`）、错误分类（`Classify`：可切换 / 不可切换）、`Base` 与 `ServiceHealth`；每个供应商写一个适配器 |
| `httpc` | HTTP 客户端：超时 / 重试（`RetryIf`、`BackoffFunc`、backup）/ 降级（`DegradeIf`、兜底链、`Degradable`）/ `FailureIf` / 拦截器 / 流式（SSE、`BodyReader`）/ 编解码（`Invoke`、`Call[T]`）/ `Execute`、`ExecuteStream` |
| `ws` | WebSocket 客户端（依赖 `github.com/coder/websocket`）：建连重试、会话超时、心跳、`OnReconnect`、降级 |
| `config` | 从目录加载 TOML（一个文件一个服务），注册到 httpc / ws；未知配置项报错、`${ENV}` 替换；函数类能力（FailureIf、RetryIf、DegradeIf、降级回调、拦截器、BeforeDial、自定义限流 / 均衡 / 编解码 / 退避）在 `config.Registry` 注册后按名字引用；声明式 `failure_rules` / `retry.rules` / `skip_paths` / `fallback_service` 无需代码（依赖 `github.com/BurntSushi/toml`） |
| `discovery` | 服务发现：`Discovery` 接口、内置 `DNS` / `File` / `Poll`（任意查询函数）；`Syncer` 防抖后注入 `Governor.SetInstances`，Watch 失败重试、本地快照（注册中心不可用时用上次列表启动） |
| `govern` | 协议无关的治理核心：动态实例（增量合并、骤降时保留实例、墓碑）、`Governor` / `Lease`、负载均衡（P2C 等、`PreferOtherTag`）、实例 / 服务熔断、限流（QPS、并发、自适应、自定义 `Limiter`）、人工摘除、运行时开关、重试预算、健康、统计、事件、Admin |

依赖方向：`router → provider → httpc / ws → govern`。HTTP 与 WebSocket 共用同一个 `Governor`，同一服务的摘除、熔断、开关、统计对两种协议同时生效。

## 请求链路

```
Do()
 └ 客户端级拦截器 → 服务级拦截器（每次调用各执行一次）
   └ 手动降级开关 ─────────────────── 强制走兜底链
     └ 服务级 QPS → 自定义限流 → 并发 ─┐
       └ 服务级熔断 ──────────────────┤ 失败 → 命中触发条件？→ Fallback / StaleCache / Static
         └ 重试 / backup（总超时、退避、重试预算）
           └ 选实例（可用快照：剔除人工摘除、熔断隔离；panic 模式兜底）
             └ 实例并发上限 → 尝试级拦截器（每次发送一次）→ 发送（单次超时）→ 回写实例熔断器 / EWMA 延迟
 └ 结束：Complete / Done / Cancel 上报服务熔断与自适应限流，归还名额
```

拦截器分三种，按配置位置命名：

| 叫法 | 配置位置 | 执行次数 | 典型用途 |
|---|---|---|---|
| 客户端级 | `httpc.Options.Interceptors`（对该 client 上的所有服务生效） | 每次调用一次，在限流之前 | 日志、指标、链路追踪 |
| 服务级 | `ServiceConfig.Interceptors` / TOML `[http] interceptors` | 每次调用一次，在限流之前 | 注入 token、设置 `LimitKey`、本地缓存 |
| 尝试级 | `ServiceConfig.AttemptInterceptors` / TOML `[http] attempt_interceptors` | 每次发送一次（含重试、backup） | 签名、时间戳、重试序号 |

客户端级和服务级都是**每次调用只执行一次**（客户端级在外层），重试不会重复经过；尝试级在选好实例之后、每次发送之前执行。

每一层的细节（拒绝时返回什么、哪些计入熔断、流式资源如何释放等）见 [docs/call-chain.md](docs/call-chain.md)。

实例可用性由多个**相互独立**的状态位决定，优先级：人工摘除 > 熔断隔离 > 权重为 0。
状态变化只标记 dirty，下次选实例时惰性重建快照，读路径无锁、无后台协程。

## 快速开始

```go
client := httpc.New(httpc.Options{
    OnEvent: func(e httpc.Event) { log.Printf("%s %s %s", e.Type, e.Instance, e.Detail) },
})
defer client.Close()

err := client.Register(httpc.ServiceConfig{
    Name: "user-svc",
    Instances: []httpc.InstanceConfig{
        {Addr: "10.0.0.1:8080", Tags: map[string]string{"idc": "bj"}},
        {Addr: "10.0.0.2:8080", Tags: map[string]string{"idc": "gz"}, Weight: 200},
    },
    Timeout:   httpc.TimeoutConfig{Total: time.Second, Attempt: 300 * time.Millisecond},
    Retry:     httpc.RetryConfig{MaxAttempts: 2, BackupDelay: 50 * time.Millisecond},
    RateLimit: httpc.RateLimitConfig{QPS: 5000, Adaptive: &httpc.AdaptiveConfig{}},
    ServiceBreaker: &httpc.ServiceBreakerConfig{ErrRate: 0.5},
    Degrade: &httpc.DegradeConfig{
        StaleCacheTTL: time.Minute,
        Fallback: func(ctx context.Context, req *httpc.Request, cause error) (*httpc.Response, error) {
            return &httpc.Response{StatusCode: 200, Body: []byte(`{"users":[]}`)}, nil
        },
    },
})

resp, err := client.Get(ctx, "user-svc", "/users?id=1")
switch {
case err != nil:                // 限流 / 熔断 / 无实例 / 超时 / 连接失败（且未被降级兜住）
    if httpc.IsLimited(err) { ... }
    if errors.Is(err, httpc.ErrServiceBreakerOpen) { ... }
case resp.Degraded:             // 降级响应，resp.DegradeCause 为原因
default:                        // 下游真实响应（5xx 也走这里，但会计入熔断）
}
```

### 人工摘除 / 降级

```go
// 单实例立即摘除，2 小时后自动恢复
client.DisableInstance("user-svc", "10.0.0.1:8080", httpc.DisableOptions{
    TTL: 2 * time.Hour, Reason: "磁盘故障", Operator: "alice",
})
// 整个机房 30s 内平滑排空
client.DisableByTag("user-svc", "idc", "bj", httpc.DisableOptions{
    Mode: httpc.ModeDrain, DrainDuration: 30 * time.Second,
})
client.EnableInstance("user-svc", "10.0.0.1:8080") // 恢复后慢启动
client.SetInstanceWeight("user-svc", "10.0.0.2:8080", 50)
client.SetDegrade("user-svc", true)               // 手动降级
```

摘除后「人工摘除 + 熔断隔离」的实例占比超过 `Protection.MaxOffRatio`（默认 50%）时会返回
`ErrOffRatioExceeded`，需显式 `Force: true`。

### Admin 接口

```go
go http.ListenAndServe("127.0.0.1:9090", client.AdminHandler()) // 只监听内网/本机，或加鉴权
```

```bash
curl 127.0.0.1:9090/services/user-svc
curl -XPOST 127.0.0.1:9090/services/user-svc/instances/10.0.0.1:8080/disable \
     -d '{"mode":"hard","ttl":"2h","reason":"磁盘故障","operator":"alice"}'
curl -XPOST 127.0.0.1:9090/services/user-svc/instances/10.0.0.1:8080/enable
curl -XPOST '127.0.0.1:9090/services/user-svc/disable?tag=idc:bj' -d '{"mode":"drain","drain":"30s"}'
curl -XPOST 127.0.0.1:9090/services/user-svc/instances/10.0.0.2:8080/weight -d '{"weight":50}'
curl -XPOST 127.0.0.1:9090/services/user-svc/degrade -d '{"on":true}'
curl -XPOST 127.0.0.1:9090/services/user-svc/features -d '{"rate_limit":false,"service_breaker":true}'
# 推送实例列表（与服务发现同一套合并与保护）；列表骤降时消失的实例暂时保留，可人工立即删除 / 继续保留
curl -XPOST 127.0.0.1:9090/services/user-svc/instances -d '[{"addr":"10.0.0.1:8080"},{"addr":"10.0.0.3:8080","weight":50}]'
curl -XPOST 127.0.0.1:9090/services/user-svc/instances/retained/remove
curl -XPOST 127.0.0.1:9090/services/user-svc/instances/retained/keep
```

### 长请求、流式与编解码

```go
// 单次放宽超时
client.Do(ctx, "svc", &httpc.Request{Method: "POST", Path: "/tts", Body: b, Timeout: 30 * time.Second})

// SSE / TTS 流：边收边读，必须 Close
resp, err := client.Do(ctx, "llm", &httpc.Request{Path: "/chat", Stream: true, Timeout: -1, IdleTimeout: 30 * time.Second})
defer resp.Close()
for sr := httpc.NewSSEReader(resp.Stream); ; {
    ev, err := sr.Next()
    if err != nil { break } // io.EOF 正常结束
    _ = ev.Data
}

// 自动编解码（默认 JSON，可用 ServiceConfig.Codec / Request.Codec 切换或自定义）
user, _, err := httpc.Call[User](ctx, client, "user-svc", &httpc.Request{Path: "/users/1"}, nil)

// 接口式：请求实现 Encode，响应实现 Decode
var out QueryResp
resp, err = client.Execute(ctx, "demo-svc", &QueryReq{A: 123, B: "123"}, &out)
```

`Client` 并发安全，一个进程创建一个并全局共享即可。

详细说明见 CLAUDE.md 第 2.12–2.14、3.5–3.7 节。

## TOML 配置

一个 `.toml` 文件对应一个服务，加载整个目录即可完成全部服务的注册。全部配置项及注释见 [`examples/config/template.toml.example`](examples/config/template.toml.example)。

```go
hc := httpc.New(httpc.Options{})
wc := ws.New(hc.Governor(), ws.Options{})

svcs, err := config.LoadAndRegister("./conf/services", config.Targets{HTTP: hc, WS: wc}, config.Options{
    ExpandEnv: true,   // 配置中的 ${VAR} 替换为环境变量
    Registry:  reg,    // 函数类能力的注册表（见下文），不传时使用 config.Default
})
```

```toml
# conf/services/user-svc.toml（文件名即服务名）
[[instances]]
addr = "${USER_SVC_HOST}:8080"

[rate_limit]
qps = 2000

[http]
timeout         = "3s"   # 总超时（含所有重试）
attempt_timeout = "1s"   # 单次尝试超时（每个实例）
```

- 有 `[ws]` 段启用 WebSocket；没有 `[ws]` 段或有 `[http]` 段启用 HTTP；也可用 `protocols = ["http", "ws"]` 显式指定。
- 写错的配置项、时长格式错误、引用了未注册的名字、服务名重复、环境变量未设置，加载时都会报错并指出文件和键名。
- 注册前会整体校验（例如启用了 ws 却没传 ws 客户端），不会出现只注册了一半的情况。

### 常见需求：直接在 TOML 中声明（无需写代码）

| 需求 | TOML 写法 |
|---|---|
| HTTP 200 但响应体表示失败，也要计入熔断 | `[[http.failure_rules]]` + `json_field = "status"`、`equals = ["error"]` |
| 某些业务码（如引擎繁忙）换实例重试 | `[[http.retry.rules]]` + `json_field = "code"`、`equals = ["1001"]` |
| 某些 503（如维护中）不重试 / 不算失败 | 规则中加 `decision = "no"` |
| 遵守下游的 Retry-After | `[http.retry] respect_retry_after = "2s"`（最长等待） |
| 降级到备用服务 | `[http.degrade] fallback_service = "user-svc-backup"`；WS：`[ws] fallback_service = "asr-backup"` |
| 某些接口永不降级 / 只有某些接口降级 | `[http.degrade] skip_paths = ["/pay"]` / `only_paths = ["/list"]` |
| 降级时返回固定内容 / 最近一次成功的响应 | `[http.degrade.static]` / `stale_cache_ttl = "1m"` |
| 按租户 / 用户 / 接口限流 | `[[rate_limit.keyed]]` + `key = "limit_key"` / `"header:X-User"` / `"path"`，`overrides` 给特定 key 单独配额 |
| 4xx 中的某些状态码（如 429）计入熔断 | `[http] failure_status_codes = [429]` |
| 重试时优先换机房 | `[balancer] prefer_other_tag = "idc"` |

规则的条件可以组合：`status`（状态码）、`json_field` + `equals`（响应体 JSON 字段，点号路径，支持数组下标）、`body_contains`（响应体包含）、`header` + `header_equals`（响应头）。写了的条件全部满足才算命中；多条规则按顺序匹配，第一条命中的生效。

```toml
# 200 + {"status":"error"} 计入熔断
[[http.failure_rules]]
json_field = "status"
equals     = ["error", "fail"]

# {"code":1001}（引擎繁忙）换实例重试
[[http.retry.rules]]
json_field = "code"
equals     = ["1001"]

[http.degrade]
triggers         = ["all"]
skip_paths       = ["/pay"]
fallback_service = "user-svc-backup"
```

### 按 key 分桶限流（按租户 / 用户 / 接口限流）

每个 key 一个独立的令牌桶：一个租户用光自己的额度，不影响其它租户。语义与服务级限流相同：
令牌按 `qps` 匀速补充，桶最多存 `burst` 个；空闲后最多瞬间放行 `burst` 个，任意 1 秒最多 `qps + burst` 个。

**1）在 TOML 中选择分桶依据**

| `key` 写法 | 按什么分桶 |
|---|---|
| `limit_key`（默认） | `Request.LimitKey` / `DialRequest.LimitKey` 的值（由调用方设置，放租户 ID、用户 ID 等） |
| `header:<名称>` | 某个请求头的值，如 `header:X-Tenant`，无需修改调用代码 |
| `path` | 请求路径（含查询串），即每个接口一个桶 |
| `method` | HTTP 方法 |

```toml
[rate_limit]
qps = 5000                       # 服务总量

[[rate_limit.keyed]]             # 每个租户 100 QPS，vip 租户单独 1000
key       = "limit_key"
qps       = 100
burst     = 20
overrides = { vip = { qps = 1000, burst = 100 } }

[[rate_limit.keyed]]             # 同时每个接口 500 QPS（多条叠加：都有令牌才放行）
key = "path"
qps = 500
```

**2）在代码中设置 `LimitKey`**（`LimitKey` 只是装 key 的字段，值由业务决定）

```go
// 直接设置
hc.Do(ctx, "asr", &httpc.Request{Path: "/x", LimitKey: tenantID})

// 接口式调用：在 Encode 中设置
func (q *QueryReq) Encode(r *httpc.Request) error {
    r.LimitKey = q.TenantID
    // ...
    return nil
}

// 统一在服务级拦截器中设置（每次调用执行一次，在限流之前；尝试级拦截器执行时限流已做完，不能用）
func setTenant(ctx context.Context, r *httpc.Request, next httpc.Invoker) (*httpc.Response, error) {
    r.LimitKey = tenantFromCtx(ctx)
    return next(ctx, r)
}

// WebSocket：按租户限制建连速率 / 会话数
conn, err := wc.Dial(ctx, "asr", &ws.DialRequest{LimitKey: tenantID})
```

**3）组合维度等复杂规则：代码中自定义分桶函数**

分桶函数可以读取 `CallInfo` 的任意字段（`LimitKey`、`HashKey`、`Path`、`Header`、`Method`、`Service`、`Protocol`）：

```go
// 按「租户 + 接口」组合分桶
byTenantPath := govern.NewKeyedLimiter(50, 10, func(c *govern.CallInfo) string {
    return c.Header.Get("X-Tenant") + "|" + c.Path
}, govern.WithKeyRate("vip|/v1/asr", 500, 50))

reg := config.NewRegistry().Limiter("tenant-path", func() govern.Limiter { return byTenantPath })
```

```toml
[rate_limit]
limiters = ["tenant-path"]       # 在 keyed 之后执行
```

不使用 TOML 时，也可以直接写进服务配置：`httpc.RateLimitConfig{Custom: []httpc.Limiter{byTenantPath}}`。

被限流时返回的错误满足 `govern.IsLimited(err)`（HTTP 包中为 `httpc.IsLimited`）；配置了降级时会按 `rate_limited` 触发条件走降级。

### 函数类能力：代码中注册，TOML 中按名字引用

TOML 无法直接写函数。需要自定义逻辑时，先在代码中给实现起一个名字注册到 `config.Registry`，再在 TOML 中引用这个名字：

```go
reg := config.NewRegistry().
    FailureIf("biz-status", bizFailure).          // func(*httpc.Request, *httpc.Response, error) httpc.FailureDecision
    RetryIf("biz-busy", busyRetry).               // func(*httpc.Request, *httpc.Response, error) httpc.RetryDecision
    Interceptor("auth", authInterceptor).         // httpc.Interceptor
    BeforeDial("sign", signHandshake).            // func(ctx, ws.DialAttempt, http.Header) error
    Limiter("global-quota", func() govern.Limiter { return redisQuota })
```

```toml
[rate_limit]
limiters = ["global-quota"]

[http]
failure_if   = "biz-status"
interceptors = ["auth"]

[http.retry]
retry_if = "biz-busy"

[ws]
before_dial = ["sign"]
```

| 注册方法 | TOML 引用 | 说明 |
|---|---|---|
| `FailureIf` | `[http] failure_if` | 失败判定（`failure_rules` 未命中时调用） |
| `RetryIf` | `[http.retry] retry_if` | 重试判定（`retry.rules` 未命中时调用） |
| `Backoff` | `[http.retry] backoff_func` | 重试退避（与 `respect_retry_after` 二选一） |
| `DegradeIf` | `[http.degrade] degrade_if` | 降级判定（`skip_paths` / `only_paths` 之后调用） |
| `Fallback` | `[http.degrade] fallback` | HTTP 降级回调（与 `fallback_service` 二选一） |
| `Interceptor` | `[http] interceptors` / `attempt_interceptors` | 服务级 / 尝试级拦截器，按顺序执行（客户端级只能在代码中配置） |
| `Codec` | `[http] codec` | 自定义编解码（如 protobuf） |
| `Limiter` | `[rate_limit] limiters` | 自定义限流（工厂函数；返回同一实例即多服务共享额度） |
| `Balancer` | `[balancer] type` | 自定义负载均衡（工厂函数，每个服务一个实例） |
| `BeforeDial` | `[ws] before_dial` | WS 握手前回调（签名、鉴权），按顺序执行 |
| `WSFallback` | `[ws] fallback` | WS 降级回调（与 `fallback_service` 二选一） |

- 同一处同时配置了声明式规则和函数时，**先按规则判断，未命中再调用函数，最后走内置规则**。
- 引用了未注册的名字，加载时报错并列出该类已注册的名字。
- 需要在注册前修改任意配置时，还可以用 `config.Options{Customize: func(s *config.Service) error {...}}`。

## 服务发现 / 动态实例

实例列表由外部注入，治理状态不丢：

```go
hc := httpc.New(httpc.Options{})
syncer := discovery.NewSyncer(hc.Governor(), discovery.SyncOptions{
    SnapshotDir: "/var/lib/app/discovery", // 列表生效后落盘；注册中心不可用时用它启动
    OnEvent:     func(e httpc.Event) { log.Println(e) },
})

hc.Register(httpc.ServiceConfig{Name: "geo", DynamicInstances: true}) // 允许初始为空
syncer.Add("geo", discovery.DNS(30*time.Second), "geo.internal:8080")

// 接自研 / Nacos / Consul 等：写一个查询函数即可（或实现 discovery.Discovery 做推送式 Watch）
syncer.Add("asr", discovery.Poll(10*time.Second, func(ctx context.Context, target string) ([]httpc.InstanceConfig, error) {
    return queryRegistry(ctx, target)
}, nil), "public/asr")

go syncer.Run(ctx)

// 也可以直接注入（与 Admin 的 POST /services/{svc}/instances 相同）
res, err := hc.Governor().SetInstances("geo", []httpc.InstanceConfig{{Addr: "10.0.0.1:8080"}})
```

TOML 中：

```toml
discovery = "dns://geo.internal:8080"        # 或 "file:///etc/app/geo.json"；reg.Discovery("nacos", d) 后可写 "nacos://public/geo"
[instance_update]                            # 可选，默认值如下
max_shrink_ratio = 0.5
shrink_confirm = "60s"
```

```go
config.LoadAndRegister(dir, config.Targets{HTTP: hc, Syncer: syncer}, config.Options{})
```

更新规则：

- **增量合并**：按地址对比，已有实例保留熔断、人工摘除、人工调权与统计；新增实例慢启动；被移除的实例保留状态 5 分钟（墓碑），期间回来即恢复。
- **防抖**：每个服务第一份列表立即生效，之后合并 1s 内的变化（持续变化时至少每 5s 提交一次）。
- **新增立即生效**：新实例、权重 / 标签变化不受任何保护限制，滚动 / 蓝绿发布时新 pod 一上线就接流量（慢启动）。
- **只保护删除**：推送列表的实例数比基准（上一次正常列表的数量）少一半以上、或为空时，判定注册中心可能异常：
  - 消失的实例暂时保留、继续参与负载均衡（真正下线的由熔断隔离）；
  - 每个实例从消失起单独计时，60s 后删除；后续推送不会重新计时，注册中心一直在变也不会无限保留；
  - 推送恢复到正常规模（如新 pod 陆续就绪）时，保留的实例立即删除，不用等；
  - 空列表期间不删除任何实例，只能人工删除。
- 例：10 个老 pod 滚动发布，注册中心报「4 老」→ 保留消失的 6 个；接着报「4 老 + 3 新」（7 ≥ 5）→ 3 个新 pod 立即接流量，6 个老 pod 立即删除。
- 单实例换地址、2 → 1、蓝绿切换（数量不变）都是立即生效。

判断骤降的规则（`[instance_update]`）：

- **只看数量**：推送的实例数 < 基准 × (1 − `max_shrink_ratio`) 才算骤降，地址换了多少不影响判断。新地址是否可用由慢启动、重试、实例熔断兜底。
- **基准随正常更新变化**：每次正常生效后，基准更新为这次的数量。因此每批只少一点的逐步缩容（如 10 → 9 → 8 …）每步都立即生效。
- **边界**：正好缩一半（10 → 5）不算骤降，立即生效；超过一半（10 → 4）时，消失的实例保留 `shrink_confirm`（默认 60s）后删除。确认是真实缩容时，可调用 `POST /services/{svc}/instances/retained/remove` 立即删除。
- **调整阈值**：

  | `max_shrink_ratio` | 10 个实例时，保留消失实例的条件 |
  |---|---|
  | 0.5（默认） | 剩 4 个及以下 |
  | 0.4 | 剩 5 个及以下（正好缩一半也会被拦住） |
  | 0.7 | 剩 2 个及以下（只拦极端情况，适合经常大幅缩容的服务） |
  | 负数 | 不检查骤降，只保护空列表 |

缩容 / 下线建议：

1. **逐步缩容，每批约 20%**：离 50% 阈值有足够余量，每批都立即生效，不会触发保留。一次缩超过一半也不会出故障，只是被缩掉的实例会多保留 60s，期间的失败靠重试和熔断兜住。
2. **每批之间留间隔**：Syncer 会把 1s 内的变化合并，持续变化时最多推迟 5s 提交，连续几批可能被合并成一次大幅缩容。建议间隔 ≥ 10s；用 DNS 服务发现时 ≥ 30s（DNS 默认 30s 解析一次）。
3. **pod 下线前继续服务一段时间**：从注册中心消失到客户端不再发请求，有「推送 + 1s 防抖」的延迟，用 DNS 时最长还要再加 30s。
   - 先从注册中心摘除，再等待，最后退出。比如 k8s 用 `preStop: sleep 15`（DNS 时用 35s 以上），`terminationGracePeriodSeconds` 要大于这个值。
   - 进程收到 SIGTERM 后继续处理已有请求，再优雅退出。
4. **k8s HPA 限制缩容速度**：

   ```yaml
   behavior:
     scaleDown:
       stabilizationWindowSeconds: 300
       policies:
       - type: Percent
         value: 20          # 每个周期最多缩 20%
         periodSeconds: 60
   ```

## 主要默认值

| 配置 | 默认 |
|---|---|
| 超时 | Total 3s，Attempt = Total |
| 重试 | 2 次尝试，重试 502/503/504、连接错误、单次超时；预算 10%，令牌上限 20 |
| 实例熔断 | 连续 5 次失败，或短窗口(50) 错误率 ≥50%，或长窗口(500) ≥20%；隔离 500ms 起翻倍，上限 30s |
| 服务熔断 | 10s 窗口、≥20 请求、错误率 ≥50% 打开；Open 5s；半开 3 个探测全部成功才关闭 |
| 保护 | MaxOffRatio 0.5，PanicThreshold 0.3，Warmup 60s，摘除 TTL 24h |
| 失败判定 | 连接错误、超时、状态码 ≥500（`IsFailureStatus` 可自定义）；调用方主动 cancel 不计入 |
| 实例列表更新 | 新增立即生效（慢启动）；列表骤降 >50% 或为空时，消失的实例保留，各自 60s 后删除（空列表需人工删除）；墓碑 5m |
| 服务发现 | 防抖 1s / 最长 5s；Watch 失败 5s 后重试；DNS 30s、File 5s、Poll 默认 10s |

各项设为负数或 `Disabled` 即可关闭，详见 `config.go` 注释。

## 运行

```bash
go test ./...
go run ./examples/demo     # 演示熔断隔离/恢复、按机房排空、比例保护、手动降级
go run ./examples/full     # 全策略自校验演示：101 项断言，输出 ✔/✘
go run ./examples/router   # router → provider → sdk 端到端：9 项断言
go run ./examples/config   # 从目录加载 TOML 服务配置（含 DNS 服务发现；模板：examples/config/template.toml.example）
```

## 目录

```
govern/    治理核心        httpc/    HTTP 客户端      ws/    WebSocket 客户端
provider/  能力接口与错误分类                       router/  供应商路由
discovery/ 服务发现与实例同步                       config/  TOML 配置加载
examples/  demo（基础）、full（全策略自校验 101 项）、router（三层架构端到端 9 项，adapters.go 为适配器模板）
```
