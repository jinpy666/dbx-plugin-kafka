package kafkaconn

// stream.go：流式消费会话（契约 §5.2/§5.4/§5.5）。
// 逻辑对照 tiny-rdm kafka_stream_service.go 重写：ring buffer 10000、
// 会话上限 20、空闲 30 分钟回收、200ms/批 50 节流 emit `kafka/stream/messages`、
// fetch 错误指数退避 500ms→30s、pause/resume/stop；read_only 禁止 commit。
//
// 事件通道经 StreamEmitter 注入（main 适配 SDK emitter），kafkaconn 不依赖
// SDK；tinyrdm 的 string(record.Value) 二进制损坏 bug 由 messageFromRecord
// 的保真形状规避。

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// 流式会话常量（§5.5）。
const (
	StreamMaxSessions = 20
	// StreamIdleTimeout 空闲回收阈值（架构评审 H-1）。「空闲」以客户端关注为
	// 准：kafka/stream/status|messages 命中即续命——面板开着就 5s 轮询 status，
	// 天然表达「用户还在看」。无人轮询的孤儿（标签页刷新/宿主强杀 webview 后
	// 的残留）即使 topic 繁忙、ring 在增长也到点一律回收，不再有永生会话。
	// flush 只刷消息流动（lastActivityUnixMs），不参与回收判定；paused 会话的
	// flush 不计活动（「暂停即放弃」语义保持，resume 已回收会话报 not found）。
	StreamIdleTimeout    = 30 * time.Minute
	StreamBatchFlush     = 200 * time.Millisecond
	StreamBatchSize      = 50
	StreamRingCapacity   = 10000
	StreamMinRetryDelay  = 500 * time.Millisecond
	StreamMaxRetryDelay  = 30 * time.Second
	StreamBackoffFactor  = 2.0
	StreamEvictScanEvery = 5 * time.Minute
	// StreamMaxConsecutiveErrors fetch 连续错误熔断阈值（评审 L）：
	// 500ms→30s 退避下连续 8 次跨度约 1 分钟，topic 永久不可达即停会话。
	StreamMaxConsecutiveErrors = 8
	// StreamBatchByteBudget 单批事件的序列化字节预算（KAFKA-H2）：SDK 单行
	// JSON 上限 8MiB，50 条满额大消息（每条 ~1.05MB wire）可到 52MB——整批
	// 事件被 SDK 丢弃且只落 stderr，前端表现为流无声卡死。按 4MiB 分批：
	// 单条消息 wire ≤ ~1.05MB（value 512KB 上限的双通道），预算必然装得下
	// 至少 3 条，不存在「单条永远发不出」的死锁。
	StreamBatchByteBudget = 4 << 20
	// StreamRingByteBudget 单会话 ring 的驻留字节预算（KAFKA-H3）：ring 只有
	// 条数上限 10000，双通道大消息单条 wire 可达 ~2MB，纯条数上限理论驻留
	// 20GB+/会话。超预算从最旧端弹出直至回落——与环形覆盖「丢最旧」语义
	// 一致，前端按 bufferSize 快照重算丢弃数，分页不受影响。20 会话最坏
	// 640MiB，与一次性消费的 256MiB 预算同一量级。
	StreamRingByteBudget = 32 << 20
)

// StreamEmitter 是流式事件出口（main 注入 SDK emitter 适配器）。
type StreamEmitter interface {
	// EmitStreamMessages 发送 kafka/stream/messages 事件。
	EmitStreamMessages(batch StreamMessageBatch)
	// EmitStreamError 发送 kafka/stream/error 事件。
	EmitStreamError(sessionID, message string)
}

// StreamMessageBatch 是 kafka/stream/messages 事件载荷（§5.4）。BufferSize
// 是发送时点的 ring 存量快照：前端据此估算被丢弃的行数（容量 10000，超出
// 覆盖最旧）。
type StreamMessageBatch struct {
	SessionID    string            `json:"sessionId"`
	Messages     []ConsumedMessage `json:"messages"`
	TotalScanned int64             `json:"totalScanned"`
	TotalMatched int64             `json:"totalMatched"`
	Paused       bool              `json:"paused"`
	BufferSize   int               `json:"bufferSize"`
}

// StreamStatus 是 kafka/stream/status 返回（§5.2）。
type StreamStatus struct {
	SessionID        string          `json:"sessionId"`
	Topic            string          `json:"topic"`
	Paused           bool            `json:"paused"`
	TotalScanned     int64           `json:"totalScanned"`
	TotalMatched     int64           `json:"totalMatched"`
	FilterErrors     int64           `json:"filterErrors,omitempty"`
	BufferSize       int             `json:"bufferSize"`
	BufferCapacity   int             `json:"bufferCapacity"`
	PartitionOffsets map[int32]int64 `json:"partitionOffsets,omitempty"`
}

// StreamMessagesResult 是 kafka/stream/messages 返回（ring buffer 历史分页）。
type StreamMessagesResult struct {
	Total    int               `json:"total"`
	Offset   int               `json:"offset"`
	Limit    int               `json:"limit"`
	Messages []ConsumedMessage `json:"messages"`
}

// StreamListResult 是 kafka/stream/list 返回（连接内会话枚举）。
type StreamListResult struct {
	Sessions []StreamStatus `json:"sessions"`
}

// ringBuffer 定容环形缓冲（非并发安全；调用方持锁）。bytes 是驻留 wire 字节
// 记账（consumeWireSizeBytes 口径），支撑 StreamRingByteBudget 逐出。
type ringBuffer struct {
	data     []ConsumedMessage
	head     int // 下一写入位
	size     int
	capacity int
	bytes    int64
}

func newRingBuffer(capacity int) *ringBuffer {
	if capacity <= 0 {
		capacity = StreamRingCapacity
	}
	return &ringBuffer{data: make([]ConsumedMessage, capacity), capacity: capacity}
}

// append 写入单条，满则覆盖最旧。
func (rb *ringBuffer) append(msg ConsumedMessage) {
	if rb.size == rb.capacity {
		// head 即最旧位置：先记出被覆盖消息的字节。
		rb.bytes -= int64(consumeWireSizeBytes(rb.data[rb.head]))
	} else {
		rb.size++
	}
	rb.data[rb.head] = msg
	rb.bytes += int64(consumeWireSizeBytes(msg))
	rb.head = (rb.head + 1) % rb.capacity
}

// appendBatch 批量写入。
func (rb *ringBuffer) appendBatch(msgs []ConsumedMessage) {
	for i := range msgs {
		rb.append(msgs[i])
	}
}

// trimToBytes 超预算时从最旧端弹出直至回落预算内，返回弹出条数。
// 单条自身超预算时会把 ring 弹空（该条不留存）。
func (rb *ringBuffer) trimToBytes(budget int64) int {
	evicted := 0
	for rb.size > 0 && rb.bytes > budget {
		oldest := (rb.head - rb.size + rb.capacity) % rb.capacity
		rb.bytes -= int64(consumeWireSizeBytes(rb.data[oldest]))
		rb.data[oldest] = ConsumedMessage{}
		rb.size--
		evicted++
	}
	return evicted
}

// Len 当前条数。
func (rb *ringBuffer) Len() int { return rb.size }

// Cap 容量。
func (rb *ringBuffer) Cap() int { return rb.capacity }

// Bytes 当前驻留 wire 字节。
func (rb *ringBuffer) Bytes() int64 { return rb.bytes }

// Page 返回 [offset, offset+limit) 快照（拷贝副本，最旧在前）。
func (rb *ringBuffer) Page(offset, limit int) []ConsumedMessage {
	if offset < 0 {
		offset = 0
	}
	if offset >= rb.size {
		return nil
	}
	end := offset + limit
	if end > rb.size {
		end = rb.size
	}
	count := end - offset
	base := (rb.head - rb.size + rb.capacity) % rb.capacity
	out := make([]ConsumedMessage, count)
	for i := 0; i < count; i++ {
		out[i] = rb.data[(base+offset+i)%rb.capacity]
	}
	return out
}

// streamSession 单个流式会话状态。
type streamSession struct {
	sessionID    string
	connectionID string
	topic        string

	client      *kgo.Client
	closeClient func()

	req    ConsumeParams
	ctx    context.Context
	cancel context.CancelFunc
	// schemaClient 非 nil 时按 req.Schema 挂载 SR 解码（StartStream 时构建）。
	schemaClient *schemaRegistryClient
	// masker applies the connection's data masking to this topic (nil = none).
	masker *topicMasker

	mu                 sync.Mutex
	ring               *ringBuffer
	partitionOffsets   map[int32]int64
	totalScanned       int64
	totalMatched       int64
	filterErrors       int64
	paused             bool
	lastActivityUnixMs int64
	// lastAttentionUnixMs 客户端关注时间：kafka/stream/status|messages 命中即
	// 刷新，是空闲回收的唯一判定信号（见 StreamIdleTimeout）。零值视作「从未
	// 被关注」，测试直构夹具需显式设置。
	lastAttentionUnixMs int64
}

// StreamRegistry 管理全部流式会话。
type StreamRegistry struct {
	mu       sync.Mutex
	next     int64
	sessions map[string]*streamSession
	// reserved 在建名额（评审 M-2）：StartStream 的 check-then-act 之间隔着
	// profile/client 构建，并发 start 可超限——reserve/admit/release 全程
	// 锁内结转，名额不变量恒成立（in-flight start 必计入 reserved 或 sessions）。
	reserved int
	Emitter  StreamEmitter // nil 安全

	// evictStop 关闭即令 evictLoop 退出（Close 幂等；nil 安全——直构字面量的
	// 测试夹具没有该通道时 Close 为 no-op）。只在进程收尾（Service.CloseAll）
	// 关闭；stream/stop all:true 走 StopAll，不影响回收循环。
	evictStop chan struct{}
}

// NewStreamRegistry 创建会话注册表，并启动空闲回收循环（§5.5「空闲 30 分钟
// 回收」的调度端：此前 EvictIdle 仅测试可达，长驻 sidecar 中过期会话（如
// topic 被删后只出不进的会话）只累积到 StreamMaxSessions 上限才报错）。
func NewStreamRegistry() *StreamRegistry {
	r := &StreamRegistry{sessions: map[string]*streamSession{}, evictStop: make(chan struct{})}
	ticker := time.NewTicker(StreamEvictScanEvery)
	go func() {
		defer ticker.Stop()
		r.evictLoop(ticker.C)
	}()
	return r
}

// evictLoop 周期扫描空闲会话；tick 注入便于测试。
func (r *StreamRegistry) evictLoop(tick <-chan time.Time) {
	for {
		select {
		case <-r.evictStop:
			return
		case <-tick:
			r.EvictIdle(time.Now().UnixMilli())
		}
	}
}

// Close 停止空闲回收循环（Service.CloseAll 进程收尾调用；幂等）。
func (r *StreamRegistry) Close() {
	if r.evictStop == nil {
		return
	}
	select {
	case <-r.evictStop:
	default:
		close(r.evictStop)
	}
}

// StartStream 创建并启动流式会话（§5.2 kafka/stream/start）。
func (s *Service) StartStream(params ConsumeParams) (*StreamStatus, error) {
	entry := s.lookup(params.ConnectionID)
	if entry == nil {
		// 未连接 + commit=true：按只读兜底拦截（与 consumeMessages 的
		// profileOf 语义一致）；非 commit 保持连接未找到错误。
		if params.Commit {
			return nil, errf("kafka profile %q is read-only; commit is blocked", params.ConnectionID)
		}
		return nil, errConnectionNotFound(params.ConnectionID)
	}
	entry.mu.Lock()
	profile := entry.profile
	entry.mu.Unlock()

	topic := trimSpace(params.Topic)
	if topic == "" {
		return nil, errf("topic is required")
	}
	if err := validateConsumeParams(params); err != nil {
		return nil, err
	}
	// 解码/解压方法预校验（对照一次性消费路径先校验）：此前非法值要到
	// runLoop 才报错，会话已注册进名额——僵尸会话占 20 上限、等 30 分钟
	// 空闲回收。建 client 前拒绝，失败不留任何注册状态。
	if _, err := normalizeDecodeMethod(params.Decode); err != nil {
		return nil, err
	}
	if _, err := normalizeDecompressMethod(params.Decompression); err != nil {
		return nil, err
	}
	// §5.5：只读策略下禁止 commit。
	if params.Commit && profile.ReadOnly {
		return nil, errf("kafka profile %q is read-only; commit is blocked", profile.Name)
	}
	// 流式会话不提交 offset（runLoop 无提交点）：此前接受 commit=true 但
	// 静默无效——诚实拒绝（对照 glue normalize 的处理风格）。
	if params.Commit {
		return nil, errf("stream sessions do not commit offsets; drop the commit parameter")
	}

	sessionID, ok := s.Streams.reserveStreamSlot()
	if !ok {
		return nil, errf("maximum %d concurrent stream sessions reached", StreamMaxSessions)
	}
	// panic 安全（评审 M-2）：SDK 每请求 recover 不杀进程，build 段 panic 会让
	// reserved 永久 +1 蚕食 20 上限且无法自愈——admit 之前的任何退出路径统一
	// 在此释放，与本仓其余路径的 defer 收尾风格对齐。
	admitted := false
	defer func() {
		if !admitted {
			s.Streams.releaseStreamSlot()
		}
	}()

	session, err := s.buildStreamSession(sessionID, profile, params, topic)
	if err != nil {
		return nil, err
	}
	s.Streams.admitStreamSlot(sessionID, session)
	admitted = true

	go s.Streams.runLoop(session)
	return s.Streams.Status(sessionID)
}

// buildStreamSession StartStream 的可失败构建段（名额已预留）：参数归一、
// consume opts、schema 挂载与消费 client 构建。失败由调用方释放名额。
func (s *Service) buildStreamSession(sessionID string, profile Profile, params ConsumeParams, topic string) (*streamSession, error) {
	partitions, err := normalizeConsumePartitions(params.Partitions)
	if err != nil {
		return nil, err
	}
	partitionOffsets, err := normalizeConsumePartitionOffsets(params.PartitionOffsets)
	if err != nil {
		return nil, err
	}
	if len(partitions) == 0 && len(partitionOffsets) > 0 {
		partitions = offsetPartitions(partitionOffsets)
	}
	isolation, err := isolationLevelValue(params.IsolationLevel)
	if err != nil {
		return nil, err
	}
	groupID := trimSpace(params.GroupID)

	consumeOpts, err := buildConsumeOpts(params, topic, groupID, partitions, partitionOffsets, isolation)
	if err != nil {
		return nil, err
	}
	client, closeClient, err := s.consumeClient(params.ConnectionID, consumeOpts...)
	if err != nil {
		return nil, err
	}
	// schema 挂载：SR 客户端在会话创建期构建一次（失败即 start 失败）。
	// wire format 解码仅支持 Confluent：provider=glue → 业务错（Phase 3 门禁）。
	// 消费 client 先建（评审 L-10）：SR 失败路径显式关闭 client，不再靠 GC。
	var schemaClient *schemaRegistryClient
	if params.Schema != nil {
		if err := s.schemaMountSupported(params.ConnectionID, params.Schema.Registry, "consume"); err != nil {
			closeClient()
			return nil, err
		}
		schemaClient, err = s.confluentClientFor(params.ConnectionID)
		if err != nil {
			closeClient()
			return nil, err
		}
	}

	sessionCtx, cancel := context.WithCancel(context.Background())
	now := time.Now().UnixMilli()
	return &streamSession{
		sessionID:           sessionID,
		connectionID:        params.ConnectionID,
		topic:               topic,
		client:              client,
		closeClient:         closeClient,
		req:                 params,
		ctx:                 sessionCtx,
		cancel:              cancel,
		schemaClient:        schemaClient,
		masker:              profile.masking.forTopic(topic),
		ring:                newRingBuffer(StreamRingCapacity),
		partitionOffsets:    map[int32]int64{},
		lastActivityUnixMs:  now,
		lastAttentionUnixMs: now,
	}, nil
}

// reserveStreamSlot 占名额（check+reserve 同临界区）。返回会话 id。
func (r *StreamRegistry) reserveStreamSlot() (string, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.sessions)+r.reserved >= StreamMaxSessions {
		return "", false
	}
	r.reserved++
	r.next++
	return sprintf("kafka-stream-%d-%d", time.Now().UnixNano(), r.next), true
}

// releaseStreamSlot 释放预留（构建失败路径）。
func (r *StreamRegistry) releaseStreamSlot() {
	r.mu.Lock()
	r.reserved--
	r.mu.Unlock()
}

// admitStreamSlot 登记会话并结转预留（先登记后结转，避免窗口期少计数）。
func (r *StreamRegistry) admitStreamSlot(sessionID string, session *streamSession) {
	r.mu.Lock()
	r.sessions[sessionID] = session
	r.reserved--
	r.mu.Unlock()
}

// StopStream 停止单个会话（或 all:true 全停，§5.2 kafka/stream/stop）。
func (s *Service) StopStream(sessionID string, all bool) {
	if all {
		s.Streams.StopAll()
		return
	}
	s.Streams.Stop(sessionID)
}

// PauseStream 暂停推送（消费继续进 ring，§5.5）。
func (s *Service) PauseStream(sessionID string) (*StreamStatus, error) {
	if err := s.Streams.setPaused(sessionID, true); err != nil {
		return nil, err
	}
	return s.Streams.Status(sessionID)
}

// ResumeStream 恢复推送。
func (s *Service) ResumeStream(sessionID string) (*StreamStatus, error) {
	if err := s.Streams.setPaused(sessionID, false); err != nil {
		return nil, err
	}
	return s.Streams.Status(sessionID)
}

// StreamStatusOf 查询会话状态（kafka/stream/status）。
func (s *Service) StreamStatusOf(sessionID string) (*StreamStatus, error) {
	return s.Streams.Status(sessionID)
}

// StreamList 列出指定连接的全部流式会话（kafka/stream/list；connectionID 空 =
// 全部连接）。标签页刷新/重开把 sessionId 留在前端内存之外后，孤儿会话此前
// 在工作台上不可见、不可停，累积到 StreamMaxSessions 后新 start 只报
// "maximum concurrent stream sessions"（评审架构 C1：会话生命周期不变量）。
func (s *Service) StreamList(connectionID string) (*StreamListResult, error) {
	return &StreamListResult{Sessions: s.Streams.StatusesFor(connectionID)}, nil
}

// StreamMessages ring buffer 历史分页（kafka/stream/messages）。
func (s *Service) StreamMessages(sessionID string, offset, limit int) (*StreamMessagesResult, error) {
	session := s.Streams.lookup(sessionID)
	if session == nil {
		return nil, errf("stream session %q not found", sessionID)
	}
	if limit <= 0 {
		limit = 100
	}
	session.mu.Lock()
	// 历史分页同样是客户端关注信号（回收判定见 StreamIdleTimeout/EvictIdle）。
	session.lastAttentionUnixMs = time.Now().UnixMilli()
	total := session.ring.Len()
	msgs := session.ring.Page(offset, limit)
	session.mu.Unlock()
	return &StreamMessagesResult{
		Total: total,
		// 回显钳位后的起点（评审 L-7）：负数 offset 此前原样回显，分页方按
		// 返回值续翻会错位。
		Offset:   max(offset, 0),
		Limit:    limit,
		Messages: msgs,
	}, nil
}

// --- registry 内部 ---

func (r *StreamRegistry) lookup(sessionID string) *streamSession {
	r.mu.Lock()
	session := r.sessions[sessionID]
	r.mu.Unlock()
	return session
}

// shutdownSession 取消上下文并关闭 client（均 nil 安全，测试/生产复用）。
func shutdownSession(session *streamSession) {
	if session == nil {
		return
	}
	if session.cancel != nil {
		session.cancel()
	}
	if session.closeClient != nil {
		session.closeClient()
	}
}

// Stop 取消并移除会话；幂等。
func (r *StreamRegistry) Stop(sessionID string) {
	r.mu.Lock()
	session := r.sessions[sessionID]
	delete(r.sessions, sessionID)
	r.mu.Unlock()
	if session == nil {
		return
	}
	shutdownSession(session)
}

// StopAll 停止全部会话（CloseAll / stream/stop all:true）。
func (r *StreamRegistry) StopAll() {
	r.mu.Lock()
	sessions := make([]*streamSession, 0, len(r.sessions))
	for _, session := range r.sessions {
		sessions = append(sessions, session)
	}
	r.sessions = map[string]*streamSession{}
	r.mu.Unlock()
	for _, session := range sessions {
		shutdownSession(session)
	}
}

// StopAllForConnection 停止某连接的全部会话（重连/断开时调用）。
func (r *StreamRegistry) StopAllForConnection(connectionID string) {
	r.mu.Lock()
	sessions := make([]*streamSession, 0)
	for _, session := range r.sessions {
		if session.connectionID == connectionID {
			sessions = append(sessions, session)
			delete(r.sessions, session.sessionID)
		}
	}
	r.mu.Unlock()
	for _, session := range sessions {
		shutdownSession(session)
	}
}

// EvictIdle 回收空闲会话：客户端关注（status/messages 轮询）超时即回收
// （架构评审 H-1；nowMs 注入便于测试）。消息流动不参与判定——无人轮询的
// 忙 topic 孤儿同样到点回收。被回收会话发 kafka/stream/error——回收此前
// 完全静默，持 sessionId 的前端把「已回收」误读成 Running 并永久轮询死会话。
func (r *StreamRegistry) EvictIdle(nowMs int64) []string {
	r.mu.Lock()
	var evict []*streamSession
	var ids []string
	for id, session := range r.sessions {
		session.mu.Lock()
		idle := nowMs-session.lastAttentionUnixMs > StreamIdleTimeout.Milliseconds()
		session.mu.Unlock()
		if idle {
			ids = append(ids, id)
			evict = append(evict, session)
			delete(r.sessions, id)
		}
	}
	r.mu.Unlock()
	for _, session := range evict {
		shutdownSession(session)
		r.emitError(session, "stream session reaped: idle timeout (no client polling for 30 minutes)")
	}
	return ids
}

// setPaused 暂停/恢复推送。
func (r *StreamRegistry) setPaused(sessionID string, paused bool) error {
	session := r.lookup(sessionID)
	if session == nil {
		return errf("stream session %q not found", sessionID)
	}
	session.mu.Lock()
	session.paused = paused
	session.mu.Unlock()
	return nil
}

// Status 会话状态快照。
func (r *StreamRegistry) Status(sessionID string) (*StreamStatus, error) {
	session := r.lookup(sessionID)
	if session == nil {
		return nil, errf("stream session %q not found", sessionID)
	}
	session.mu.Lock()
	defer session.mu.Unlock()
	// 关注续命（评审架构 H-1）：面板开着就轮询 status，命中即视为「用户还在」；
	// 无人轮询的孤儿不受益（回收判定见 EvictIdle）。
	session.lastAttentionUnixMs = time.Now().UnixMilli()
	offsets := make(map[int32]int64, len(session.partitionOffsets))
	for k, v := range session.partitionOffsets {
		offsets[k] = v
	}
	return &StreamStatus{
		SessionID:        session.sessionID,
		Topic:            session.topic,
		Paused:           session.paused,
		TotalScanned:     session.totalScanned,
		TotalMatched:     session.totalMatched,
		FilterErrors:     session.filterErrors,
		BufferSize:       session.ring.Len(),
		BufferCapacity:   session.ring.Cap(),
		PartitionOffsets: offsets,
	}, nil
}

// StatusesFor 返回指定连接的全部流式会话状态快照（MCP kafka_ui_state 的
// stream 附加段用；connectionId 空 = 全部连接）。按 sessionId 升序稳定排序。
func (r *StreamRegistry) StatusesFor(connectionID string) []StreamStatus {
	r.mu.Lock()
	targets := make([]*streamSession, 0, len(r.sessions))
	for _, session := range r.sessions {
		if connectionID == "" || session.connectionID == connectionID {
			targets = append(targets, session)
		}
	}
	r.mu.Unlock()

	statuses := make([]StreamStatus, 0, len(targets))
	for _, session := range targets {
		status, err := r.Status(session.sessionID)
		if err != nil {
			continue
		}
		statuses = append(statuses, *status)
	}
	sort.Slice(statuses, func(i, j int) bool { return statuses[i].SessionID < statuses[j].SessionID })
	return statuses
}

// streamBatchShouldFlush 批次推送判定（KAFKA-H2 双阈值）：条数将超上限或
// 字节将超预算即先 flush；空批恒不 flush（单条消息 wire ≤ ~1.05MB 远小于
// 预算，任何单条都装得进新批，不存在发不出的死锁）。
func streamBatchShouldFlush(batchLen, batchBytes, nextWire int) bool {
	if batchLen == 0 {
		return false
	}
	return batchLen+1 > StreamBatchSize || batchBytes+nextWire > StreamBatchByteBudget
}

// runLoop 消费主循环：节流 emit + ring 写入 + 指数退避（tinyrdm
// processStream :413 重写；计数与 ring 仅经 session.mu 保护读写）。
func (r *StreamRegistry) runLoop(session *streamSession) {
	// KAFKA-M1：任何退出路径都要把会话从注册表摘除——此前熔断/入口校验失败
	// 只发事件就 return，会话以「活跃」状态滞留至 30 分钟空闲回收，
	// kafka/stream/status 一直返回冻结的正常快照。Stop 幂等，正常 stop 路径
	// 不受影响；放首行以覆盖入口校验错误等早期 return。
	defer r.Stop(session.sessionID)

	matcher, err := newConsumeTextMatcher(session.req)
	if err != nil {
		r.emitError(session, err.Error())
		return
	}
	masker := session.masker
	smartFilter, err := compileCelFilter(session.req.CelFilter)
	if err != nil {
		r.emitError(session, err.Error())
		return
	}
	decodeMethod, err := normalizeDecodeMethod(session.req.Decode)
	if err != nil {
		r.emitError(session, err.Error())
		return
	}
	keySerde, valueSerde, err := consumeSerdes(session.req)
	if err != nil {
		r.emitError(session, err.Error())
		return
	}
	decompressMethod, err := normalizeDecompressMethod(session.req.Decompression)
	if err != nil {
		r.emitError(session, err.Error())
		return
	}
	// schema 挂载（Phase 2）：per-session 解码器（SR 客户端 + 元数据缓存）。
	// 取数预算挂在会话 context 上（见 schemaDecoder.requestContext）。
	var schemaDec *schemaDecoder
	if session.req.Schema != nil && session.schemaClient != nil {
		schemaDec = newSchemaDecoder(session.schemaClient, session.req.Schema)
		schemaDec.bindContext(session.ctx)
	}

	batch := make([]ConsumedMessage, 0, StreamBatchSize)
	batchBytes := 0
	ticker := time.NewTicker(StreamBatchFlush)
	defer ticker.Stop()
	defer func() { r.flush(session, &batch) }()

	retryDelay := StreamMinRetryDelay
	consecutiveErrors := 0
	for {
		select {
		case <-session.ctx.Done():
			return
		case <-ticker.C:
			if len(batch) > 0 {
				r.flush(session, &batch)
				batchBytes = 0
			}
		default:
		}

		// poll 以 200ms 为上限：PollRecords 无记录时会一直阻塞在 ctx 上，
		// 若直接用 session.ctx，ticker 分支永远得不到调度，batch 无法按时
		// flush（Phase 1 遗留：ring/事件只在"消息持续流动"时才推送）。
		pollCtx, pollCancel := context.WithTimeout(session.ctx, StreamBatchFlush)
		fetches := session.client.PollRecords(pollCtx, StreamBatchSize)
		pollCancel()
		if fetchErr := fetches.Err(); fetchErr != nil && !isDeadline(fetchErr) {
			// 会话已在停止中（shutdown 先 cancel 后关 client）：关闭与阻塞中
			// 的 poll 竞态可能返回 ErrClientClosed——按真实 fetch 错误处理会
			// 向前端发一条假的 kafka/stream/error。静默返回，会话即将摘除。
			if session.ctx.Err() != nil || errors.Is(fetchErr, kgo.ErrClientClosed) {
				return
			}
			// 连续错误熔断（评审 L）：topic 永久不可达时指数退避只封频率不封
			// 次数，每周期向前端 spam 一次错误直至 30 分钟空闲回收。连续 8 次
			//（500ms→30s 退避，跨度约 1 分钟）后停止会话；退出统一经
			// runLoop 入口的 defer Stop 摘除注册（KAFKA-M1）。
			consecutiveErrors++
			r.emitError(session, fetchErr.Error())
			if consecutiveErrors >= StreamMaxConsecutiveErrors {
				r.emitError(session, fmt.Sprintf("stream stopped after %d consecutive fetch errors", consecutiveErrors))
				return
			}
			select {
			case <-session.ctx.Done():
				return
			case <-time.After(retryDelay):
			}
			retryDelay = time.Duration(float64(retryDelay) * StreamBackoffFactor)
			if retryDelay > StreamMaxRetryDelay {
				retryDelay = StreamMaxRetryDelay
			}
			continue
		}
		consecutiveErrors = 0
		retryDelay = StreamMinRetryDelay

		iter := fetches.RecordIter()
		for !iter.Done() {
			record := iter.Next()
			session.mu.Lock()
			session.totalScanned++
			nextPartitionOffset(session.partitionOffsets, record)
			session.mu.Unlock()

			// Key SerDe first: masking and filters see the deserialized key.
			rawKey := record.Key
			keyErr := ""
			if keySerde != "" && record.Key != nil {
				if out, serdeErr := deserialize(keySerde, record.Key, nil, true); serdeErr != nil {
					keyErr = "key " + keySerde + ": " + serdeErr.Error()
				} else {
					keyed := *record
					keyed.Key = out
					record = &keyed
				}
			}
			value := record.Value
			decoded := false
			decodeErr := ""
			valueDecoded := false
			var recordSchemaInfo *schemaValueInfo
			ensureValueDecoded := func() {
				if valueDecoded {
					return
				}
				valueDecoded = true
				value, decoded, decodeErr = decodeConsumeValue(record.Value, decodeMethod, decompressMethod)
				if valueSerde != "" && decodeErr == "" {
					if out, serdeErr := deserialize(valueSerde, value, rawKey, false); serdeErr != nil {
						decodeErr = valueSerde + ": " + serdeErr.Error()
					} else {
						value, decoded = out, true
					}
				}
				if schemaDec != nil {
					out, info, schemaErr := schemaDec.decode(session.ctx, value)
					if schemaErr != nil {
						if decodeErr == "" {
							decodeErr = "schema: " + schemaErr.Error()
						} else {
							decodeErr = decodeErr + "; schema: " + schemaErr.Error()
						}
						return
					}
					value = out
					decoded = true
					info.Subject = firstNonEmpty(info.Subject, trimSpace(session.req.Schema.Subject))
					recordSchemaInfo = &info
				}
			}
			// Masking runs before every filter so filters can't probe masked data.
			if masker != nil {
				masked := *record
				if masker.masksKey() {
					masked.Key = masker.maskKey(record.Key)
				}
				if masker.masksValue() && record.Value != nil {
					ensureValueDecoded()
					value = masker.maskValue(value)
					masked.Value = value
				}
				record = &masked
			}
			if !recordMatches(session.req, matcher, record) {
				continue
			}
			if fieldFiltersNeedValue(session.req.FieldFilters) {
				ensureValueDecoded()
			}
			if !fieldFiltersMatch(session.req.FieldFilters, matcher, record, value) {
				continue
			}
			if smartFilter != nil {
				ensureValueDecoded()
				ok, filterErr := smartFilter.match(celRecordFromKafka(record, value))
				if filterErr != nil {
					session.mu.Lock()
					session.filterErrors++
					session.mu.Unlock()
				}
				if !ok {
					continue
				}
			}
			session.mu.Lock()
			session.totalMatched++
			session.mu.Unlock()

			ensureValueDecoded()
			// 流式会话是工作台路径：保持 valueText/valueBase64 双通道（评审
			// H-1 的 skipValueBase64 仅用于 digest 一次性消费）。
			if keyErr != "" {
				decodeErr = strings.TrimPrefix(decodeErr+"; "+keyErr, "; ")
			}
			msg := messageFromRecordWithSchema(record, value, decoded, decodeErr, false, recordSchemaInfo, false)
			wire := consumeWireSizeBytes(msg)
			if streamBatchShouldFlush(len(batch), batchBytes, wire) {
				r.flush(session, &batch)
				batchBytes = 0
			}
			batchBytes += wire
			batch = append(batch, msg)
		}
		if session.ctx.Err() != nil {
			return
		}
	}
}

// flush 写 ring + 节流 emit。paused 时只入 ring 不推送、也不计活动
// （lastActivityUnixMs，仅消息流动记录，不参与回收判定——见 EvictIdle）。
func (r *StreamRegistry) flush(session *streamSession, batch *[]ConsumedMessage) {
	if batch == nil || len(*batch) == 0 {
		return
	}
	msgs := *batch
	*batch = make([]ConsumedMessage, 0, StreamBatchSize)

	session.mu.Lock()
	// 仅非 paused 时刷活性：paused 会话若停在繁忙 topic 上，无条件刷新会让
	// 「暂停即放弃」的会话（含刷新/换标签后的孤儿）永不满足 30 分钟空闲回收。
	// paused 超时被回收后 resume 报 not found，调用方重启会话即可；存活孤儿
	// 在回收前经 kafka/stream/list 对用户可见。
	if !session.paused {
		session.lastActivityUnixMs = time.Now().UnixMilli()
	}
	session.ring.appendBatch(msgs)
	session.ring.trimToBytes(StreamRingByteBudget)
	paused := session.paused
	totalScanned := session.totalScanned
	totalMatched := session.totalMatched
	bufferSize := session.ring.Len()
	session.mu.Unlock()

	if r.Emitter == nil || paused {
		return
	}
	r.Emitter.EmitStreamMessages(StreamMessageBatch{
		SessionID:    session.sessionID,
		Messages:     msgs,
		TotalScanned: totalScanned,
		TotalMatched: totalMatched,
		Paused:       paused,
		BufferSize:   bufferSize,
	})
}

// emitError 发送会话错误事件。
func (r *StreamRegistry) emitError(session *streamSession, message string) {
	if r.Emitter == nil {
		return
	}
	r.Emitter.EmitStreamError(session.sessionID, message)
}
