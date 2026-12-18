package kafkaconn

// analysis.go：topic 全量分析（Kafbat parity：TopicAnalysisService）。
//
//	kafka/topics/analysis/start   启动后台扫描（同连接同 topic 只跑一个）
//	kafka/topics/analysis/status  进度 + 完成后的统计结果
//	kafka/topics/analysis/cancel  取消
//
// 扫描范围是启动时刻的 [start, end) offset 快照；统计口径与 kafbat 一致：
// 消息数、offset/时间戳范围、空 key/value 数、key/value 字节大小分布（sum/
// min/max/avg/p50/p75/p95/p99/p999）、近似去重数（HyperLogLog）、近 14 天
// 每小时消息数。分位数基于 4096 容量蓄水池抽样，去重数为 HLL(p=14) 估算，
// 误差约 1%。消息内容只在内存中哈希，不落盘、不回传。

import (
	"context"
	"hash/maphash"
	"math"
	"math/bits"
	"math/rand/v2"
	"sort"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// --- 结果形状 ---

// AnalysisSizeStats 字节大小分布。
type AnalysisSizeStats struct {
	Sum     int64 `json:"sum"`
	Min     int64 `json:"min"`
	Max     int64 `json:"max"`
	Avg     int64 `json:"avg"`
	P50     int64 `json:"p50"`
	P75     int64 `json:"p75"`
	P95     int64 `json:"p95"`
	P99     int64 `json:"p99"`
	P999    int64 `json:"p999"`
	Samples int64 `json:"samples"`
}

// AnalysisHourlyCount 小时桶（hourStart 为 unix ms）。
type AnalysisHourlyCount struct {
	HourStart int64 `json:"hourStart"`
	Count     int64 `json:"count"`
}

// AnalysisStats 一个分区或整个 topic 的统计。
type AnalysisStats struct {
	Partition        *int32                `json:"partition,omitempty"`
	TotalMessages    int64                 `json:"totalMessages"`
	MinOffset        *int64                `json:"minOffset,omitempty"`
	MaxOffset        *int64                `json:"maxOffset,omitempty"`
	MinTimestamp     *int64                `json:"minTimestamp,omitempty"`
	MaxTimestamp     *int64                `json:"maxTimestamp,omitempty"`
	NullKeys         int64                 `json:"nullKeys"`
	NullValues       int64                 `json:"nullValues"`
	ApproxUniqKeys   int64                 `json:"approxUniqKeys"`
	ApproxUniqValues int64                 `json:"approxUniqValues"`
	KeySize          AnalysisSizeStats     `json:"keySize"`
	ValueSize        AnalysisSizeStats     `json:"valueSize"`
	HourlyCounts     []AnalysisHourlyCount `json:"hourlyCounts,omitempty"`
}

// AnalysisResult 完成后的结果。
type AnalysisResult struct {
	Total      AnalysisStats   `json:"total"`
	Partitions []AnalysisStats `json:"partitions"`
}

// AnalysisStatus kafka/topics/analysis/* 的统一返回。
type AnalysisStatus struct {
	Topic      string          `json:"topic"`
	State      string          `json:"state"` // none | running | completed | canceled | failed
	Scanned    int64           `json:"scanned"`
	Total      int64           `json:"total"`
	Percent    float64         `json:"percent"`
	StartedAt  int64           `json:"startedAt,omitempty"`
	FinishedAt int64           `json:"finishedAt,omitempty"`
	Error      string          `json:"error,omitempty"`
	Result     *AnalysisResult `json:"result,omitempty"`
}

// --- 注册表 ---

type analysisJob struct {
	mu     sync.Mutex
	status AnalysisStatus
	cancel context.CancelFunc
}

func (j *analysisJob) snapshot() AnalysisStatus {
	j.mu.Lock()
	defer j.mu.Unlock()
	out := j.status
	if out.Total > 0 {
		out.Percent = math.Min(100, float64(int64(float64(out.Scanned)/float64(out.Total)*1000))/10)
	} else if out.State == "completed" {
		out.Percent = 100
	}
	return out
}

type analysisRegistry struct {
	mu   sync.Mutex
	jobs map[string]*analysisJob
}

func analysisKey(connectionID, topic string) string { return connectionID + "\x00" + topic }

func (r *analysisRegistry) get(key string) *analysisJob {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.jobs[key]
}

// cancelConnection 断连时取消该连接全部分析（由 Disconnect/CloseAll 调用）。
func (r *analysisRegistry) cancelConnection(connectionID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	prefix := connectionID + "\x00"
	for key, job := range r.jobs {
		if len(key) >= len(prefix) && key[:len(prefix)] == prefix {
			job.cancel()
			delete(r.jobs, key)
		}
	}
}

// cancelAll 进程退出时取消全部分析。
func (r *analysisRegistry) cancelAll() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for key, job := range r.jobs {
		job.cancel()
		delete(r.jobs, key)
	}
}

// analysisIdleTimeout 连续无新记录即视为扫完（事务控制记录/压缩空洞会让
// 末尾 offset 永远读不到）。
var analysisIdleTimeout = 5 * time.Second

// StartTopicAnalysis 实现 kafka/topics/analysis/start。
func (s *Service) StartTopicAnalysis(ctx context.Context, req AdminRequest) (*AnalysisStatus, error) {
	topic := trimSpace(req.Topic)
	if topic == "" {
		return nil, &InvalidParamsError{Msg: "topic is required"}
	}
	key := analysisKey(req.ConnectionID, topic)
	if job := s.analyses.get(key); job != nil {
		if snap := job.snapshot(); snap.State == "running" {
			return &snap, nil
		}
	}
	var starts, ends kadm.ListedOffsets
	err := s.withAdmin(req.ConnectionID, func(client *kgo.Client) error {
		admin := kadm.NewClient(client)
		cctx, cancel := context.WithTimeout(ctx, adminTimeout)
		defer cancel()
		var err error
		if starts, err = admin.ListStartOffsets(cctx, topic); err != nil {
			return err
		}
		if ends, err = admin.ListEndOffsets(cctx, topic); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if _, ok := ends[topic]; !ok {
		return nil, errf("topic %q not found", topic)
	}
	bounds := map[int32][2]int64{}
	var total int64
	for p, end := range ends[topic] {
		if end.Err != nil {
			return nil, end.Err
		}
		start := int64(0)
		if so, ok := starts[topic][p]; ok && so.Err == nil {
			start = so.Offset
		}
		bounds[p] = [2]int64{start, end.Offset}
		if end.Offset > start {
			total += end.Offset - start
		}
	}

	jobCtx, cancel := context.WithCancel(context.Background())
	job := &analysisJob{cancel: cancel, status: AnalysisStatus{Topic: topic, State: "running", Total: total, StartedAt: time.Now().UnixMilli()}}
	s.analyses.mu.Lock()
	if s.analyses.jobs == nil {
		s.analyses.jobs = map[string]*analysisJob{}
	}
	if old := s.analyses.jobs[key]; old != nil {
		old.cancel()
	}
	s.analyses.jobs[key] = job
	s.analyses.mu.Unlock()

	go s.runTopicAnalysis(jobCtx, req.ConnectionID, topic, bounds, job)
	snap := job.snapshot()
	return &snap, nil
}

// TopicAnalysisStatus 实现 kafka/topics/analysis/status（无任务 → state=none）。
func (s *Service) TopicAnalysisStatus(_ context.Context, req AdminRequest) (*AnalysisStatus, error) {
	topic := trimSpace(req.Topic)
	if topic == "" {
		return nil, &InvalidParamsError{Msg: "topic is required"}
	}
	job := s.analyses.get(analysisKey(req.ConnectionID, topic))
	if job == nil {
		return &AnalysisStatus{Topic: topic, State: "none"}, nil
	}
	snap := job.snapshot()
	return &snap, nil
}

// CancelTopicAnalysis 实现 kafka/topics/analysis/cancel。
func (s *Service) CancelTopicAnalysis(ctx context.Context, req AdminRequest) (*AnalysisStatus, error) {
	topic := trimSpace(req.Topic)
	if topic == "" {
		return nil, &InvalidParamsError{Msg: "topic is required"}
	}
	if job := s.analyses.get(analysisKey(req.ConnectionID, topic)); job != nil {
		job.cancel()
	}
	return s.TopicAnalysisStatus(ctx, req)
}

func (s *Service) runTopicAnalysis(ctx context.Context, connectionID, topic string, bounds map[int32][2]int64, job *analysisJob) {
	finish := func(state, message string, result *AnalysisResult) {
		job.mu.Lock()
		defer job.mu.Unlock()
		if job.status.State != "running" {
			return
		}
		job.status.State = state
		job.status.Error = message
		job.status.Result = result
		job.status.FinishedAt = time.Now().UnixMilli()
	}
	agg := newTopicAggregator(time.Now())
	offsets := map[int32]kgo.Offset{}
	pending := map[int32]int64{} // partition → 最后一个待读 offset
	for p, b := range bounds {
		agg.partition(p)
		if b[1] > b[0] {
			offsets[p] = kgo.NewOffset().At(b[0])
			pending[p] = b[1] - 1
		}
	}
	if len(pending) == 0 {
		finish("completed", "", agg.result())
		return
	}
	client, closeClient, err := s.consumeClient(connectionID,
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: offsets}),
		kgo.FetchMaxWait(500*time.Millisecond),
	)
	if err != nil {
		finish("failed", err.Error(), nil)
		return
	}
	defer closeClient()

	lastProgress := time.Now()
	for len(pending) > 0 {
		pollCtx, cancel := context.WithTimeout(ctx, time.Second)
		fetches := client.PollFetches(pollCtx)
		cancel()
		if ctx.Err() != nil {
			finish("canceled", "", nil)
			return
		}
		var fatal error
		fetches.EachError(func(_ string, _ int32, ferr error) {
			if ferr != context.DeadlineExceeded && ferr != context.Canceled && fatal == nil {
				fatal = ferr
			}
		})
		if fatal != nil {
			finish("failed", fatal.Error(), nil)
			return
		}
		count := 0
		fetches.EachRecord(func(rec *kgo.Record) {
			last, ok := pending[rec.Partition]
			if !ok || rec.Offset > last {
				return
			}
			agg.apply(rec)
			count++
			if rec.Offset >= last {
				delete(pending, rec.Partition)
			}
		})
		if count > 0 {
			lastProgress = time.Now()
			job.mu.Lock()
			job.status.Scanned += int64(count)
			job.mu.Unlock()
		} else if time.Since(lastProgress) > analysisIdleTimeout {
			break
		}
	}
	finish("completed", "", agg.result())
}

// --- 聚合 ---

type sizeAgg struct {
	sum, min, max, n int64
	reservoir        []int64
}

const reservoirSize = 4096

func (a *sizeAgg) apply(size int64, rng *rand.Rand) {
	if a.n == 0 || size < a.min {
		a.min = size
	}
	if a.n == 0 || size > a.max {
		a.max = size
	}
	a.sum += size
	a.n++
	if len(a.reservoir) < reservoirSize {
		a.reservoir = append(a.reservoir, size)
	} else if j := rng.Int64N(a.n); j < reservoirSize {
		a.reservoir[j] = size
	}
}

func (a *sizeAgg) stats() AnalysisSizeStats {
	if a.n == 0 {
		return AnalysisSizeStats{}
	}
	sorted := append([]int64(nil), a.reservoir...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	q := func(p float64) int64 {
		idx := int(math.Ceil(p*float64(len(sorted)))) - 1
		if idx < 0 {
			idx = 0
		}
		return sorted[idx]
	}
	return AnalysisSizeStats{Sum: a.sum, Min: a.min, Max: a.max, Avg: a.sum / a.n, P50: q(0.5), P75: q(0.75), P95: q(0.95), P99: q(0.99), P999: q(0.999), Samples: a.n}
}

type statsAgg struct {
	partition            *int32
	total                int64
	minOff, maxOff       int64
	minTs, maxTs         int64
	nullKeys, nullValues int64
	keys, values         sizeAgg
	uniqKeys, uniqValues *hll
	hourly               map[int64]int64
}

func newStatsAgg(partition *int32, hourly bool) *statsAgg {
	a := &statsAgg{partition: partition, uniqKeys: newHLL(), uniqValues: newHLL()}
	if hourly {
		a.hourly = map[int64]int64{}
	}
	return a
}

func (a *statsAgg) apply(rec *kgo.Record, ts int64, rng *rand.Rand, hourlyFloor int64) {
	if a.total == 0 || rec.Offset < a.minOff {
		a.minOff = rec.Offset
	}
	if a.total == 0 || rec.Offset > a.maxOff {
		a.maxOff = rec.Offset
	}
	if a.total == 0 || ts < a.minTs {
		a.minTs = ts
	}
	if a.total == 0 || ts > a.maxTs {
		a.maxTs = ts
	}
	a.total++
	if rec.Key == nil {
		a.nullKeys++
	} else {
		a.keys.apply(int64(len(rec.Key)), rng)
		a.uniqKeys.add(rec.Key)
	}
	if rec.Value == nil {
		a.nullValues++
	} else {
		a.values.apply(int64(len(rec.Value)), rng)
		a.uniqValues.add(rec.Value)
	}
	if a.hourly != nil && ts > hourlyFloor {
		a.hourly[ts-ts%3_600_000]++
	}
}

func (a *statsAgg) stats() AnalysisStats {
	out := AnalysisStats{Partition: a.partition, TotalMessages: a.total, NullKeys: a.nullKeys, NullValues: a.nullValues, KeySize: a.keys.stats(), ValueSize: a.values.stats()}
	if a.total > 0 {
		minOff, maxOff, minTs, maxTs := a.minOff, a.maxOff, a.minTs, a.maxTs
		out.MinOffset, out.MaxOffset, out.MinTimestamp, out.MaxTimestamp = &minOff, &maxOff, &minTs, &maxTs
		// HLL 误差可能让估计值超过实际条数（kafbat 同款截断）。
		out.ApproxUniqKeys = min(a.keys.n, a.uniqKeys.estimate())
		out.ApproxUniqValues = min(a.values.n, a.uniqValues.estimate())
	}
	if a.hourly != nil {
		out.HourlyCounts = make([]AnalysisHourlyCount, 0, len(a.hourly))
		for hour, n := range a.hourly {
			out.HourlyCounts = append(out.HourlyCounts, AnalysisHourlyCount{HourStart: hour, Count: n})
		}
		sort.Slice(out.HourlyCounts, func(i, j int) bool { return out.HourlyCounts[i].HourStart < out.HourlyCounts[j].HourStart })
	}
	return out
}

type topicAggregator struct {
	total       *statsAgg
	partitions  map[int32]*statsAgg
	rng         *rand.Rand
	hourlyFloor int64
}

func newTopicAggregator(now time.Time) *topicAggregator {
	return &topicAggregator{
		total:       newStatsAgg(nil, true),
		partitions:  map[int32]*statsAgg{},
		rng:         rand.New(rand.NewPCG(uint64(now.UnixNano()), 0x9e3779b97f4a7c15)),
		hourlyFloor: now.Add(-14 * 24 * time.Hour).UnixMilli(),
	}
}

func (t *topicAggregator) partition(p int32) *statsAgg {
	agg := t.partitions[p]
	if agg == nil {
		pp := p
		agg = newStatsAgg(&pp, false)
		t.partitions[p] = agg
	}
	return agg
}

func (t *topicAggregator) apply(rec *kgo.Record) {
	ts := rec.Timestamp.UnixMilli()
	t.total.apply(rec, ts, t.rng, t.hourlyFloor)
	t.partition(rec.Partition).apply(rec, ts, t.rng, t.hourlyFloor)
}

func (t *topicAggregator) result() *AnalysisResult {
	out := &AnalysisResult{Total: t.total.stats(), Partitions: make([]AnalysisStats, 0, len(t.partitions))}
	for _, agg := range t.partitions {
		out.Partitions = append(out.Partitions, agg.stats())
	}
	sort.Slice(out.Partitions, func(i, j int) bool { return *out.Partitions[i].Partition < *out.Partitions[j].Partition })
	return out
}

// --- HyperLogLog（p=14，16 KiB/草图） ---

const hllP = 14
const hllM = 1 << hllP

var hllSeed = maphash.MakeSeed()

type hll struct{ registers []uint8 }

func newHLL() *hll { return &hll{registers: make([]uint8, hllM)} }

func (h *hll) add(data []byte) {
	x := maphash.Bytes(hllSeed, data)
	idx := x >> (64 - hllP)
	rank := uint8(bits.LeadingZeros64(x<<hllP|1<<(hllP-1)) + 1)
	if rank > h.registers[idx] {
		h.registers[idx] = rank
	}
}

func (h *hll) estimate() int64 {
	sum := 0.0
	zeros := 0
	for _, r := range h.registers {
		sum += 1.0 / float64(uint64(1)<<r)
		if r == 0 {
			zeros++
		}
	}
	m := float64(hllM)
	alpha := 0.7213 / (1 + 1.079/m)
	est := alpha * m * m / sum
	if est <= 2.5*m && zeros > 0 {
		est = m * math.Log(m/float64(zeros)) // linear counting
	}
	return int64(est + 0.5)
}
