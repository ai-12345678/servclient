package govern

import "time"

// EventType 治理事件类型。
type EventType string

const (
	EventInstanceIsolated   EventType = "instance_isolated"    // 实例被熔断隔离
	EventInstanceRecovered  EventType = "instance_recovered"   // 隔离到期，实例恢复（进入慢启动）
	EventInstanceDisabled   EventType = "instance_disabled"    // 人工摘除
	EventInstanceEnabled    EventType = "instance_enabled"     // 人工恢复或摘除 TTL 到期
	EventWeightChanged      EventType = "weight_changed"       // 人工调整权重
	EventPanicModeOn        EventType = "panic_mode_on"        // 健康实例过少，忽略熔断隔离
	EventPanicModeOff       EventType = "panic_mode_off"       //
	EventBreakerStateChange EventType = "breaker_state_change" // 服务级熔断状态变化
	EventDegradeSwitch      EventType = "degrade_switch"       // 手动降级开关变化
	EventInstancesUpdated   EventType = "instances_updated"    // 动态实例列表已生效（新增 / 移除 / 更新）
	EventInstancesRetained  EventType = "instances_retained"   // 列表可疑（骤降 / 空列表），消失的实例暂时保留
	EventFeatureSwitch      EventType = "feature_switch"       // 治理能力运行时开关变化（SetFeature）
)

// Event 治理事件，可用于日志、告警、审计。
type Event struct {
	Time     time.Time `json:"time"`
	Service  string    `json:"service"`
	Instance string    `json:"instance,omitempty"`
	Type     EventType `json:"type"`
	Detail   string    `json:"detail,omitempty"`
}
