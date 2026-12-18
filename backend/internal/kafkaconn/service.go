// service.go（A 路）：连接表与生命周期。
// 相对 tiny-rdm 的改造：
//   - profile 从 SQLite/参数 → lifecycle params 构造（M0 文档 §3.1）；
//   - 连接持久化走宿主 ConnectionConfig，sidecar 只存内存连接表；
//   - admin client 按 connectionId 缓存复用（client.go），consume/stream
//     per-request 新建；
//   - 凭据（sasl_password/tls_client_key）与 Profile 分离，只存内存 connEntry。

package kafkaconn

import (
	"context"
	"fmt"
	"io"
	"reflect"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"io.dbx.kafka.plugin/internal/lifecycle"
)

// uuidNewString 短别名（预设 id 兜底）。
func uuidNewString() string {
	return uuid.NewString()
}

// Service 持有全部活动连接；并发安全（SDK 每请求一个 goroutine）。
type Service struct {
	mu    sync.Mutex
	conns map[string]*connEntry

	// 消费 client 复用池（consume_pool.go）：一次性消费按「连接+消费形状」
	// 缓存 kgo client，复用前重置起点；断连/退出时随连接一起关闭。
	consumePoolMu sync.Mutex
	consumePool   map[string]*consumePoolEntry

	// Audit 是写操作审计回调（§5.4）：由 main 注入（audit.jsonl 落盘 +
	// kafka/audit 事件）。kafkaconn 不直接依赖 store/SDK。nil 时静默跳过。
	Audit func(rec AuditRecord)

	// Presets 提供预设持久化（main.go 注入 store-backed 实现）。
	// nil 时 kafka/presets/* 返回业务错误。
	Presets PresetStore
	// presetsMu 串行化预设读改写（评审 M-3）：Save/Remove 是
	// Load→改→Save 三步，无锁时并发写互相覆盖丢更新。
	presetsMu sync.Mutex

	// Streams 提供流式会话管理（stream.go；NewService 时初始化）。
	Streams *StreamRegistry

	// consumeCancels 在途一次性消费的取消句柄（consume_cancel.go）：工作台
	// 停止按钮按 consumeId 提前中断扫描窗口。零值可用。
	consumeCancels consumeCancelRegistry

	// analyses 在途/已完成的 topic 全量分析（analysis.go）。零值可用。
	analyses analysisRegistry

	// testDiagSink 覆盖 connection/test 诊断输出目标（nil → stderr；单测
	// 注入 buffer 断言脱敏摘要）。见 diag.go。
	testDiagSink io.Writer
	// testTimeout 覆盖 connection/test 总预算（0 → defaultTestTimeout；仅
	// 单测注入短超时，生产恒走默认）。
	testTimeout time.Duration
}

// NewService 创建空连接表。
func NewService() *Service {
	return &Service{
		conns:       map[string]*connEntry{},
		consumePool: map[string]*consumePoolEntry{},
		Streams:     NewStreamRegistry(),
	}
}

// Connect 处理 connection/connect：解析 lifecycle params → 存连接表。
// 惰性建连（首个领域调用才拨号）；幂等：重复 connect 覆盖配置并断开旧实例
// （指纹失效自动重建 client；旧流式会话全部停止）。
func (s *Service) Connect(params *lifecycle.Params) error {
	profile, secrets, err := NewProfileFromLifecycle(params)
	if err != nil {
		return err
	}
	target := connTarget{Host: params.Runtime.Host, Port: params.Runtime.Port, Proxy: params.Runtime.Proxy}

	// KAFKA-M3：幂等重连短路。mcp/call 桥每次工具调用都携带 lifecycle 即
	// Connect（幂等覆盖语义），前端对同一保存连接的刷新/重试也常触发——
	// 配置完全未变时保留旧 entry：admin client 与 SR/Glue 缓存原样复用，
	// 在途流式会话与消费池不被误杀。profile/secrets/target 发布后不可变，
	// 锁外读安全（entry 构造后原子替换）。
	s.mu.Lock()
	if old := s.conns[profile.ID]; old != nil && sameConnectionConfig(old, profile, secrets, target) {
		s.mu.Unlock()
		return nil
	}
	s.mu.Unlock()

	// 审查 L5（2026-09-26）：tls_insecure_skip_verify=true 的连接必留痕。
	// 生命周期配置应用是单次 emit 点（TCP 重连不重走 Connect，不刷屏）；
	// Result 走三值契约的 success（store 折算 ok），警示语义放 Detail，
	// 不引入第四种 result 值。短路路径不重复 emit。
	if profile.TLSInsecureSkipVerify {
		s.emitAudit(profile.ID, "connection-configure", profile.Name, "success",
			"TLS certificate verification is disabled (tlsInsecureSkipVerify=true)")
	}

	entry := &connEntry{
		profile: profile,
		secrets: secrets,
		target:  target,
		status:  "idle",
		// statuses 契约字段（评审 L-4）：此前恒 0，前端时间线无从展示。
		connectedAt: time.Now().UnixMilli(),
	}

	s.mu.Lock()
	old := s.conns[profile.ID]
	s.conns[profile.ID] = entry
	s.mu.Unlock()

	if old != nil {
		old.mu.Lock()
		old.closeLocked()
		old.mu.Unlock()
		// 同 id 重连可能换了集群/凭据：旧流式会话立刻停止（它们的
		// per-request client 已随 session 关闭，这里只是兜底清理状态）；
		// 消费池条目同步失效——池 key 不含连接配置，不失效则同形状消费
		// 命中旧集群的 client（admin 面经指纹重建，消费面在此对齐）。
		s.Streams.StopAllForConnection(profile.ID)
		s.consumePoolCloseFor(profile.ID)
	}
	return nil
}

// sameConnectionConfig 报告两个连接配置是否完全一致（KAFKA-M3 短路判定）。
// Profile 含切片字段（BootstrapServers 等），connTarget.Proxy 是指针——
// 统一走 DeepEqual，逐字段手抄必然在加新字段时漏比对。
func sameConnectionConfig(old *connEntry, profile Profile, secrets connSecrets, target connTarget) bool {
	return reflect.DeepEqual(old.profile, profile) &&
		reflect.DeepEqual(old.secrets, secrets) &&
		reflect.DeepEqual(old.target, target)
}

// Test 处理 connection/test：立即拨号 + ListBrokers 真实 metadata 探活；
// 成功返回描述 message。不缓存连接、不残留状态（§5.1）。
//
// 诊断与超时（issue #28）：总预算 defaultTestTimeout（小于宿主默认 10s，
// 让 sidecar 的精确错误先返回）；单请求 deadline 放宽到 testRequestOverhead
// （TCP+TLS+SASL+metadata 全程共用）。失败/成功均输出一行脱敏摘要到
// testDiagSink，franz-go 内部 WARN（拨号地址、SASL 认证错误等）同 sink；
// 失败时返回值附带拨号目标与协议面摘要（%w 保留原始错误供前端分类）。
func (s *Service) Test(ctx context.Context, params *lifecycle.Params) (string, error) {
	profile, secrets, err := NewProfileFromLifecycle(params)
	if err != nil {
		return "", err
	}
	entry := &connEntry{
		profile: profile,
		secrets: secrets,
		target:  connTarget{Host: params.Runtime.Host, Port: params.Runtime.Port, Proxy: params.Runtime.Proxy},
		status:  "idle",
	}

	// 解析实际拨号种子（ZK 源先经 ZK 发现；语义与 brokers/list 一致）。
	seeds := entry.seedBrokers()
	if entry.profile.ConnectionSource == ConnectionSourceZookeeper {
		resolved, seedErr := zkSeedsForTest(ctx, entry.profile)
		if seedErr != nil {
			return "", seedErr
		}
		seeds = resolved
	}
	opts, tlsConfig, err := entry.buildClientOptsWithSeeds(seeds, true)
	if err != nil {
		return "", err
	}

	timeout := s.testTimeout
	if timeout <= 0 {
		timeout = defaultTestTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	diag := newTestDiag(s.testDiagSink)
	opts = append(opts,
		kgo.RequestTimeoutOverhead(testRequestOverhead),
		kgoTestLogger(diag.sink),
	)
	// 代理路由保留既有 runtime SOCKS5 拨号器（自带 TLS 包装）；直连时由
	// 探针拨号器接管 TCP/TLS 分阶段计时（含自行完成 TLS，见 dialer 注释）。
	if entry.target.Proxy == nil {
		opts = append(opts, kgo.Dialer(diag.dialer(tlsConfig)))
	}

	start := time.Now()
	client, err := kgo.NewClient(opts...)
	if err != nil {
		return "", err
	}
	defer client.Close()

	admin := kadm.NewClient(client)
	brokers, err := admin.ListBrokers(ctx)
	elapsed := time.Since(start)
	summary := testDiagSummary{
		seeds:      seeds,
		seedSource: seedSourceLabel(entry),
		profile:    profile,
		elapsed:    elapsed,
	}
	if err != nil {
		summary.status = "failed"
		summary.err = err.Error()
		diag.emit(summary)
		return "", fmt.Errorf("connect to %s failed after %s (%s): %w",
			strings.Join(seeds, ","), elapsed.Round(time.Millisecond), securitySummary(profile), err)
	}
	summary.status = "ok"
	summary.brokers = len(brokers)
	diag.emit(summary)
	message := fmt.Sprintf("connected to %s (%d broker(s), protocol=%s)",
		strings.Join(profile.BootstrapServers, ","), len(brokers), profile.SecurityProtocol)
	return message, nil
}

// Disconnect 处理 connection/disconnect：关闭并移除连接表条目 + 停全部
// 流式会话；幂等。
func (s *Service) Disconnect(connectionID string) {
	if connectionID == "" {
		return
	}
	s.Streams.StopAllForConnection(connectionID)
	s.consumePoolCloseFor(connectionID)
	s.analyses.cancelConnection(connectionID)

	s.mu.Lock()
	entry := s.conns[connectionID]
	delete(s.conns, connectionID)
	s.mu.Unlock()
	if entry == nil {
		return
	}
	entry.mu.Lock()
	entry.closeLocked()
	entry.mu.Unlock()
}

// CloseAll 在进程退出前释放全部连接与流式会话（Serve() 返回后调用，M0 §3.2）。
func (s *Service) CloseAll() {
	s.Streams.StopAll()
	s.Streams.Close() // 停空闲回收循环（§5.5 调度端，见 stream.go）
	s.consumePoolCloseAll()
	s.analyses.cancelAll()

	s.mu.Lock()
	entries := make([]*connEntry, 0, len(s.conns))
	for id, entry := range s.conns {
		entries = append(entries, entry)
		delete(s.conns, id)
	}
	s.mu.Unlock()
	for _, entry := range entries {
		entry.mu.Lock()
		entry.closeLocked()
		entry.mu.Unlock()
	}
}

// SnapshotStatuses 返回连接状态表（契约 §5.2 kafka/connections/statuses）。
// 凭据不出现；Bootstrap 是服务端列表逗号拼接。
func (s *Service) SnapshotStatuses() []ConnectionStatus {
	s.mu.Lock()
	entries := make([]*connEntry, 0, len(s.conns))
	for _, entry := range s.conns {
		entries = append(entries, entry)
	}
	s.mu.Unlock()

	statuses := make([]ConnectionStatus, 0, len(entries))
	for _, entry := range entries {
		// profile 发布后不可变（评审 M-6），无需持 entry.mu；状态面走
		// statusMu 细粒度锁——慢 admin RPC 不再阻塞本快照。
		statusValue, lastErr, lastUsedAt := entry.statusSnapshot()
		status := ConnectionStatus{
			ConnectionID:     entry.profile.ID,
			Name:             entry.profile.Name,
			Bootstrap:        strings.Join(entry.profile.BootstrapServers, ","),
			Status:           statusForContract(statusValue),
			ReadOnly:         entry.profile.ReadOnly,
			AllowDelete:      entry.profile.AllowDelete && !entry.profile.ReadOnly,
			ConnectedAt:      entry.connectedAt,
			LastUsedAt:       lastUsedAt,
			Error:            lastErr,
			ConnectionSource: entry.profile.ConnectionSource,
		}
		// Phase 2/3 摘要：SR（开关 mode + provider + url/registryName，不含
		// 凭据）与 Kerberos（仅 enabled）。开关=none 或未配置任何 SR 时给出
		// provider=none；旧连接（无开关）mode 省略、provider 走自动探测。
		switch entry.profile.schemaProviderConfigured() {
		case schemaProviderConfluent:
			status.SchemaRegistry = &SchemaRegistryStatus{
				Enabled:  true,
				Provider: schemaProviderConfluent,
				Mode:     entry.profile.SchemaRegistry,
				URL:      entry.profile.SRURL,
			}
		case schemaProviderGlue:
			status.SchemaRegistry = &SchemaRegistryStatus{
				Enabled:      true,
				Provider:     schemaProviderGlue,
				Mode:         entry.profile.SchemaRegistry,
				RegistryName: entry.profile.GlueRegistryName,
			}
		case schemaProviderBoth:
			status.SchemaRegistry = &SchemaRegistryStatus{
				Enabled:      true,
				Provider:     schemaProviderBoth,
				Mode:         entry.profile.SchemaRegistry,
				URL:          entry.profile.SRURL,
				RegistryName: entry.profile.GlueRegistryName,
			}
		default:
			status.SchemaRegistry = &SchemaRegistryStatus{
				Enabled:  false,
				Provider: schemaProviderNone,
				Mode:     entry.profile.SchemaRegistry,
			}
		}
		if entry.profile.kerberosEnabled() {
			status.Kerberos = &KerberosStatus{Enabled: true}
		}
		// Lane 3（conn-properties）：粘贴 properties 导入摘要（仅键名/计数，
		// 值一律不透出；未使用导入时为 nil 省略）。
		status.PropertiesImport = entry.profile.PropertiesImport
		statuses = append(statuses, status)
	}
	return statuses
}

// lookup 返回连接条目（含空白 trim；kafka/connections/statuses 为全局视图
// 可省 connectionId）。
func (s *Service) lookup(connectionID string) *connEntry {
	connectionID = strings.TrimSpace(connectionID)
	if connectionID == "" {
		return nil
	}
	s.mu.Lock()
	entry := s.conns[connectionID]
	s.mu.Unlock()
	return entry
}

// profileOf 返回连接 Profile 副本（策略判定用；未连接时返回空 Profile，
// 门禁以 read_only=true 语义兜底拒绝写）。
func (s *Service) profileOf(connectionID string) Profile {
	entry := s.lookup(connectionID)
	if entry == nil {
		return Profile{ReadOnly: true}
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()
	return entry.profile
}

// emitAudit 触发审计回调（nil 安全）。领域层写操作成功/拒绝后调用；
// Target 只含资源名，Detail 不含消息值/凭据。
func (s *Service) emitAudit(connectionID, action, target, result, detail string) {
	s.emitAuditSource("", connectionID, action, target, result, detail)
}

// emitAuditSource 与 emitAudit 相同，但允许调用方标注来源（MCP 设计 §4：
// MCP 写路径 source="mcp"；工作台路径传空串不携带该字段）。
func (s *Service) emitAuditSource(source, connectionID, action, target, result, detail string) {
	if s.Audit == nil {
		return
	}
	s.Audit(AuditRecord{
		ConnectionID: connectionID,
		Action:       action,
		Target:       target,
		Result:       result,
		Detail:       detail,
		Source:       source,
	})
}

// PolicyOf 返回连接策略字段（只读 / 允许删除），供 MCP 工具清单剔除写工具
// （MCP 设计 §4：不注册而非注册了再报错）。未连接连接按只读兜底（与
// profileOf 一致）。
func (s *Service) PolicyOf(connectionID string) (readOnly, allowDelete bool) {
	profile := s.profileOf(connectionID)
	return profile.ReadOnly, profile.AllowDelete
}

// --- 预设（kafka/presets/*，照 ldap/presets 形态） ---

// ListPresets 返回消费/过滤预设。
func (s *Service) ListPresets() ([]ConsumePreset, error) {
	if s.Presets == nil {
		return nil, errf("preset store is unavailable")
	}
	return s.Presets.LoadPresets()
}

// SavePreset 保存预设（id 空 = 新建，uuid 兜底；非空 = 覆盖）。
// presetsMu 串行化读改写（并发 Save/Remove 无锁会丢更新）。
func (s *Service) SavePreset(preset ConsumePreset) (*ConsumePreset, error) {
	if s.Presets == nil {
		return nil, errf("preset store is unavailable")
	}
	preset.ID = trimSpace(preset.ID)
	if preset.ID == "" {
		preset.ID = uuidNewString()
	}
	preset.Name = trimSpace(preset.Name)
	if preset.Name == "" {
		return nil, errf("preset name is required")
	}
	s.presetsMu.Lock()
	defer s.presetsMu.Unlock()
	presets, err := s.Presets.LoadPresets()
	if err != nil {
		return nil, err
	}
	replaced := false
	for i := range presets {
		if presets[i].ID == preset.ID {
			presets[i] = preset
			replaced = true
			break
		}
	}
	if !replaced {
		presets = append(presets, preset)
	}
	if err := s.Presets.SavePresets(presets); err != nil {
		return nil, err
	}
	return &preset, nil
}

// RemovePreset 删除预设；不存在报错。
func (s *Service) RemovePreset(id string) error {
	if s.Presets == nil {
		return errf("preset store is unavailable")
	}
	id = trimSpace(id)
	if id == "" {
		return errf("preset id is required")
	}
	s.presetsMu.Lock()
	defer s.presetsMu.Unlock()
	presets, err := s.Presets.LoadPresets()
	if err != nil {
		return err
	}
	out := presets[:0]
	found := false
	for _, preset := range presets {
		if preset.ID == id {
			found = true
			continue
		}
		out = append(out, preset)
	}
	if !found {
		return errf("preset %q not found", id)
	}
	return s.Presets.SavePresets(out)
}

func errConnectionNotFound(connectionID string) error {
	return errf("connection %q is not connected; call connection/connect first", connectionID)
}

// statusForContract 把内部 status 折算为契约三态：connected | idle | error。
func statusForContract(status string) string {
	switch status {
	case "connected":
		return "connected"
	case "error":
		return "error"
	default: // idle（connect 后未建连）、closed
		return "idle"
	}
}
