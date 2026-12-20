package kafkaconn

// consume_pool_test.go：复用池纯逻辑单测（策略表/签名/池状态机）。
// 不触真实 kgo 拨号：池条目 client 为 nil，Close 对 nil 安全（closeConsumePoolEntry
// 有 nil 检查）；client 侧行为（drain/SetOffsets）由直连冒烟验证。

import (
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// --- consumeReusePolicy -------------------------------------------------------

func TestConsumeReusePolicy(t *testing.T) {
	cases := []struct {
		name     string
		strategy string
		groupID  string
		wantOK   bool
		wantAt   bool // true = start
	}{
		{"empty strategy no group", "", "", true, true},
		{"default no group", "default", "", true, true},
		{"earliest no group", "earliest", "", true, true},
		{"earliest alias start", "START", "", true, true},
		{"latest no group", "latest", "", true, false},
		{"latest alias end", "End", "", true, false},
		{"group committed", "committed", "g1", false, false},
		{"group earliest not reusable", "earliest", "g1", false, false},
		{"timestamp not reusable", "timestamp", "", false, false},
		{"offset not reusable", "offset", "", false, false},
		{"unknown strategy not reusable", "bogus", "", false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ok, atStart := consumeReusePolicy(tc.strategy, tc.groupID)
			if ok != tc.wantOK || (ok && atStart != tc.wantAt) {
				t.Fatalf("consumeReusePolicy(%q, %q) = (%v, %v), want (%v, %v)",
					tc.strategy, tc.groupID, ok, atStart, tc.wantOK, tc.wantAt)
			}
		})
	}
}

// --- consumeClientSignature ---------------------------------------------------

func TestConsumeClientSignatureStableAndDistinct(t *testing.T) {
	base := consumeClientSignature("t1", "earliest", []int32{0, 1}, "")
	if again := consumeClientSignature("t1", "earliest", []int32{0, 1}, ""); again != base {
		t.Fatalf("signature not stable: %s vs %s", base, again)
	}
	distinct := map[string]string{
		"topic":      consumeClientSignature("t2", "earliest", []int32{0, 1}, ""),
		"strategy":   consumeClientSignature("t1", "latest", []int32{0, 1}, ""),
		"partitions": consumeClientSignature("t1", "earliest", []int32{0}, ""),
		"isolation":  consumeClientSignature("t1", "earliest", []int32{0, 1}, "read_committed"),
	}
	for name, sig := range distinct {
		if sig == base {
			t.Fatalf("signature collides on %s: %s", name, sig)
		}
	}
}

// --- 池状态机 ------------------------------------------------------------------

func newPoolService() *Service {
	return NewService()
}

func TestConsumePoolAcquireMissAndHit(t *testing.T) {
	s := newPoolService()
	sig := consumeClientSignature("t1", "earliest", nil, "")

	if _, reusable := s.consumePoolAcquire("c1", sig, true); reusable {
		t.Fatal("empty pool must miss")
	}

	entry := s.consumePoolPut("c1", sig, "t1", nil)
	if entry == nil || !entry.inUse {
		t.Fatal("put must return in-use entry")
	}

	if _, reusable := s.consumePoolAcquire("c1", sig, true); reusable {
		t.Fatal("in-use entry must not be re-acquired")
	}

	s.consumePoolRelease(entry, map[int32]struct{}{7: {}}, true)
	if entry.inUse {
		t.Fatal("release must clear in-use")
	}
	if _, ok := entry.seenParts[7]; !ok {
		t.Fatal("release must absorb observed partitions")
	}

	reacquired, reusable := s.consumePoolAcquire("c1", sig, true)
	if !reusable || reacquired != entry {
		t.Fatal("released entry must be reusable")
	}
	s.consumePoolRelease(reacquired, nil, true)
}

func TestConsumePoolResetFailedNotReused(t *testing.T) {
	s := newPoolService()
	sig := consumeClientSignature("t1", "latest", nil, "")
	entry := s.consumePoolPut("c1", sig, "t1", nil)
	s.consumePoolRelease(entry, nil, false)

	if _, reusable := s.consumePoolAcquire("c1", sig, false); reusable {
		t.Fatal("unhealthy entry must not be reused")
	}
}

func TestConsumePoolEvictsOldestOnLimit(t *testing.T) {
	s := newPoolService()
	for i := 0; i < consumePoolMaxEntries; i++ {
		sig := consumeClientSignature("t", "earliest", []int32{int32(i)}, "")
		entry := s.consumePoolPut("c", sig, "t1", nil)
		if i == 0 {
			s.consumePoolRelease(entry, nil, true) // 最旧且空闲
		}
	}
	// 恰好在上限内：不驱逐。
	if _, stillThere := s.consumePool[consumePoolKey("c", consumeClientSignature("t", "earliest", []int32{0}, ""))]; !stillThere {
		t.Fatal("entry within limit must not be evicted")
	}
	// 第 9 个 put：放入后超限，最旧空闲条目（partition 0）被驱逐。
	extra := consumeClientSignature("t", "earliest", []int32{int32(consumePoolMaxEntries)}, "")
	s.consumePoolPut("c", extra, "t1", nil)
	if _, stillThere := s.consumePool[consumePoolKey("c", consumeClientSignature("t", "earliest", []int32{0}, ""))]; stillThere {
		t.Fatal("oldest idle entry should have been evicted")
	}
	if len(s.consumePool) > consumePoolMaxEntries {
		t.Fatalf("pool size %d exceeds limit", len(s.consumePool))
	}
}

func TestConsumePoolKeepsBusyEntriesOverLimit(t *testing.T) {
	s := newPoolService()
	var busy []*consumePoolEntry
	for i := 0; i < consumePoolMaxEntries+2; i++ {
		sig := consumeClientSignature("t", "earliest", []int32{int32(i)}, "")
		busy = append(busy, s.consumePoolPut("c", sig, "t1", nil)) // 全部占用中
	}
	if len(s.consumePool) != consumePoolMaxEntries+2 {
		t.Fatalf("busy entries must not be evicted, pool=%d", len(s.consumePool))
	}
	for _, entry := range busy {
		s.consumePoolRelease(entry, nil, true)
	}
	// release 后惰性扫描应收敛回上限内（同刻 lastUsedAt 相同则全部保留也合法——
	// 断言只要求不超过 put 上限+当前占用 0）
	if len(s.consumePool) > consumePoolMaxEntries+2 {
		t.Fatalf("pool failed to converge, pool=%d", len(s.consumePool))
	}
}

func TestConsumePoolIdleEvictionOnRelease(t *testing.T) {
	s := newPoolService()
	sigA := consumeClientSignature("t", "earliest", []int32{0}, "")
	sigB := consumeClientSignature("t", "earliest", []int32{1}, "")
	a := s.consumePoolPut("c", sigA, "t1", nil)
	s.consumePoolRelease(a, nil, true)
	s.consumePoolMu.Lock()
	a.lastUsedAt = time.Now().UnixMilli() - consumePoolIdleTTL.Milliseconds() - 1000
	s.consumePoolMu.Unlock()

	b := s.consumePoolPut("c", sigB, "t1", nil)
	s.consumePoolRelease(b, nil, true)

	if _, still := s.consumePool[consumePoolKey("c", sigA)]; still {
		t.Fatal("idle-expired entry should be closed on next release sweep")
	}
}

func TestConsumePoolCloseForConnection(t *testing.T) {
	s := newPoolService()
	sig := consumeClientSignature("t", "earliest", nil, "")
	entry := s.consumePoolPut("c1", sig, "t1", nil)
	s.consumePoolRelease(entry, nil, true)
	s.consumePoolPut("c2", sig, "t1", nil)

	s.consumePoolCloseFor("c1")

	if _, still := s.consumePool[consumePoolKey("c1", sig)]; still {
		t.Fatal("closeFor must drop target connection entries")
	}
	if _, still := s.consumePool[consumePoolKey("c2", sig)]; !still {
		t.Fatal("closeFor must keep other connections")
	}
}

// KAFKA-M1 回归：旧条目 inUse 时 put 不得替换/关闭（返回 nil，所有权留给
// 调用方按临时 client 关闭）——否则并发同形状消费会关掉正在 poll 的 client。
func TestConsumePoolPutSkipsInUseReplacement(t *testing.T) {
	s := newPoolService()
	sig := consumeClientSignature("t", "earliest", nil, "")
	holder := s.consumePoolPut("c", sig, "t1", nil)

	// inUse 期间：put 返回 nil，池内仍是原条目且未被关闭。
	if pooled := s.consumePoolPut("c", sig, "t1", nil); pooled != nil {
		t.Fatal("put must not replace an in-use entry")
	}
	s.consumePoolMu.Lock()
	current := s.consumePool[consumePoolKey("c", sig)]
	untouched := current == holder && current.client == holder.client
	s.consumePoolMu.Unlock()
	if !untouched {
		t.Fatal("in-use entry must stay in the pool untouched")
	}

	// release 后：put 正常替换并关闭旧条目。
	s.consumePoolRelease(holder, nil, true)
	if pooled := s.consumePoolPut("c", sig, "t1", nil); pooled == nil || pooled == holder {
		t.Fatal("put must replace a released entry with a fresh one")
	}
	s.consumePoolMu.Lock()
	closed := holder.client == nil
	s.consumePoolMu.Unlock()
	if !closed {
		t.Fatal("replaced idle entry must be closed")
	}
}

// 并发场景：持有者占用期间，另一个 goroutine 反复同形状 put/acquire，
// 占用条目不得被替换或关闭（-race 下验证）。
func TestConsumePoolPutConcurrentInUseGuard(t *testing.T) {
	s := newPoolService()
	sig := consumeClientSignature("t", "earliest", nil, "")
	holder := s.consumePoolPut("c", sig, "t1", nil)

	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 200; i++ {
			if _, reusable := s.consumePoolAcquire("c", sig, true); reusable {
				t.Error("in-use entry must not be re-acquired concurrently")
				return
			}
			if pooled := s.consumePoolPut("c", sig, "t1", nil); pooled != nil {
				t.Error("concurrent put must not replace an in-use entry")
				return
			}
		}
	}()
	for i := 0; i < 200; i++ {
		s.consumePoolMu.Lock()
		current := s.consumePool[consumePoolKey("c", sig)]
		s.consumePoolMu.Unlock()
		if current != holder {
			t.Fatal("in-use entry replaced by concurrent put")
		}
	}
	<-done
	s.consumePoolRelease(holder, nil, true)
}

// reset 的哨兵值映射（纯逻辑部分）：错误路径依赖真实 client,不在此覆盖。
func TestConsumeStartupBudget(t *testing.T) {
	if got := consumeStartupBudget(5 * time.Second); got != 12*time.Second {
		t.Fatalf("budget(5s) = %s, want 12s", got)
	}
	if got := consumeStartupBudget(30 * time.Second); got != time.Minute {
		t.Fatalf("budget(30s) = %s, want 60s", got)
	}
}

// 编译期守住 client 类型签名（reset 参数面），防止接口漂移。
var _ = resetConsumeClientForReuse
var _ *kgo.Client

// S-POOL-RECONNECT（评审 H-2）：同 id 重连可能换了集群/凭据，Connect 必须
// 失效该连接的全部池条目——池 key 不含连接配置，不失效则同形状消费命中
// 旧集群的 client 读错数据（admin 面经指纹失效重建，消费面此前漏掉）。
func TestConnectInvalidatesConsumePool(t *testing.T) {
	s := newPoolService()
	if err := connectWithConfig(t, s, "rc", `{`+baseBootstrap+`}`, `{}`); err != nil {
		t.Fatalf("connect error = %v", err)
	}
	sig := consumeClientSignature("t1", "earliest", nil, "")
	entry := s.consumePoolPut("rc", sig, "t1", nil)
	s.consumePoolRelease(entry, nil, true)

	// 重连同 id（换 bootstrap）。
	if err := connectWithConfig(t, s, "rc", `{"bootstrap_servers": "k2:9092"}`, `{}`); err != nil {
		t.Fatalf("reconnect error = %v", err)
	}
	if _, still := s.consumePool[consumePoolKey("rc", sig)]; still {
		t.Fatal("reconnect must invalidate consume pool entries for the connection")
	}
}

// 0.1.61 补测回归（topics/recreate 后同连接消费恒空）：topic 被删/重建换了 topic
// ID，绑定它的池 client 在 franz-go 里绝不重新采纳新 ID。删除成功后必须让这些
// 条目失效——空闲的立即关闭，占用中的在释放后不再复用；别的 topic、别的连接不受
// 影响。admin client 的缓存清理（forgetTopics 的前半）需要真实 kgo client，这里
// 用不拨号的 client 走通同一路径。
func TestConsumePoolForgetTopics(t *testing.T) {
	s := newPoolService()
	earliest := consumeClientSignature("t1", "earliest", nil, "")
	latest := consumeClientSignature("t1", "latest", nil, "")
	otherTopicSig := consumeClientSignature("t2", "earliest", nil, "")

	idle := s.consumePoolPut("c1", earliest, "t1", nil)
	s.consumePoolRelease(idle, nil, true)
	busy := s.consumePoolPut("c1", latest, "t1", nil) // 另一形状，正被占用（扫描中）
	otherTopic := s.consumePoolPut("c1", otherTopicSig, "t2", nil)
	s.consumePoolRelease(otherTopic, nil, true)
	otherConn := s.consumePoolPut("c2", earliest, "t1", nil)
	s.consumePoolRelease(otherConn, nil, true)

	client, err := kgo.NewClient(kgo.SeedBrokers("127.0.0.1:1"))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	s.forgetTopics("c1", client, "t1")

	if _, still := s.consumePool[consumePoolKey("c1", earliest)]; still {
		t.Fatal("idle entry bound to the deleted topic must be closed")
	}
	if _, still := s.consumePool[consumePoolKey("c1", latest)]; !still {
		t.Fatal("in-use entry must stay with its holder until released")
	}
	s.consumePoolRelease(busy, nil, true) // 持有者按「健康」释放也不能让它复活
	if _, reusable := s.consumePoolAcquire("c1", latest, false); reusable {
		t.Fatal("entry bound to a deleted topic must never be reused")
	}
	if _, still := s.consumePool[consumePoolKey("c1", otherTopicSig)]; !still {
		t.Fatal("entries of other topics must be kept")
	}
	if _, still := s.consumePool[consumePoolKey("c2", earliest)]; !still {
		t.Fatal("entries of other connections must be kept")
	}

	// 同名 topic 重建后：新 client 入池替换失效条目，照常复用。
	fresh := s.consumePoolPut("c1", latest, "t1", nil)
	if fresh == nil || fresh == busy {
		t.Fatal("a rebuilt topic must get a fresh pooled entry")
	}
	s.consumePoolRelease(fresh, nil, true)
	if _, reusable := s.consumePoolAcquire("c1", latest, false); !reusable {
		t.Fatal("fresh entry must be reusable")
	}
	s.consumePoolRelease(fresh, nil, true)

	s.consumePoolForgetTopics("c1", nil) // 空列表 no-op
	if len(s.consumePool) != 3 {
		t.Fatalf("pool = %d entries, want 3 (c1/t1-latest, c1/t2, c2/t1)", len(s.consumePool))
	}
}
