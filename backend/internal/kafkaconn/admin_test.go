package kafkaconn

// admin_test.go：Kafbat parity 管理面扩展的离线单测（纯函数 + 门禁矩阵；
// 门禁放行后走 127.0.0.1:1 立即拒绝，不依赖真实 broker）。

import (
	"context"
	"errors"
	"math"
	"math/rand/v2"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

func strp(s string) *string { return &s }

func TestClusterStatsFromMetadata(t *testing.T) {
	meta := kadm.Metadata{
		Cluster:    "c-1",
		Controller: 1,
		Brokers:    kadm.BrokerDetails{{NodeID: 1, Host: "a", Port: 9092}, {NodeID: 2, Host: "b", Port: 9092}},
		Topics: kadm.TopicDetails{
			"orders": {Topic: "orders", Partitions: kadm.PartitionDetails{
				0: {Partition: 0, Leader: 1, Replicas: []int32{1, 2}, ISR: []int32{1, 2}},
				1: {Partition: 1, Leader: 2, Replicas: []int32{2, 1}, ISR: []int32{2}},
				2: {Partition: 2, Leader: -1, Replicas: []int32{1, 2}, ISR: []int32{}},
			}},
			"__consumer_offsets": {Topic: "__consumer_offsets", IsInternal: true, Partitions: kadm.PartitionDetails{
				0: {Partition: 0, Leader: 1, Replicas: []int32{1}, ISR: []int32{1}},
			}},
		},
	}
	stats := clusterStatsFromMetadata(meta)
	if stats.TopicCount != 1 || stats.InternalTopicCount != 1 || stats.PartitionCount != 4 {
		t.Fatalf("counts = %+v", stats)
	}
	if stats.OnlinePartitionCount != 3 || stats.OfflinePartitionCount != 1 || stats.UnderReplicatedPartitions != 2 {
		t.Fatalf("partition health = %+v", stats)
	}
	if stats.ReplicaCount != 7 || stats.InSyncReplicaCount != 4 || stats.OutOfSyncReplicaCount != 3 {
		t.Fatalf("replicas = %+v", stats)
	}
	if len(stats.Brokers) != 2 || stats.Brokers[0].NodeID != 1 || !stats.Brokers[0].Controller || stats.Brokers[0].Leaders != 2 {
		t.Fatalf("brokers = %+v", stats.Brokers)
	}
}

func TestPlanReplicaAssignmentIncrease(t *testing.T) {
	current := map[int32][]int32{0: {1}, 1: {2}, 2: {3}}
	usage := map[int32]int{1: 1, 2: 1, 3: 1}
	got := planReplicaAssignment(current, usage, 2)
	for p, replicas := range got {
		if len(replicas) != 2 || replicas[0] != current[p][0] {
			t.Fatalf("partition %d replicas = %v (leader must stay first)", p, replicas)
		}
		if replicas[0] == replicas[1] {
			t.Fatalf("duplicate replica: %v", replicas)
		}
	}
	// 贪心按负载挑选：新增副本不会全部落在同一 broker。
	load := map[int32]int{}
	for _, r := range got {
		for _, id := range r {
			load[id]++
		}
	}
	for id, n := range load {
		if n > 3 {
			t.Fatalf("broker %d overloaded: %v", id, load)
		}
	}
}

func TestPlanReplicaAssignmentDecreaseKeepsLeaderAndDropsOffline(t *testing.T) {
	current := map[int32][]int32{0: {1, 2, 3}, 1: {2, 3, 9}}
	usage := map[int32]int{1: 5, 2: 1, 3: 9} // broker 9 离线
	got := planReplicaAssignment(current, usage, 1)
	if !reflect.DeepEqual(got[0], []int32{1}) || !reflect.DeepEqual(got[1], []int32{2}) {
		t.Fatalf("got %v", got)
	}
	got = planReplicaAssignment(map[int32][]int32{0: {1, 2, 3}}, usage, 2)
	if !reflect.DeepEqual(got[0], []int32{1, 2}) { // 去掉负载最高的 3
		t.Fatalf("got %v", got)
	}
}

func TestGroupLagSummariesTopicFilter(t *testing.T) {
	lags := kadm.DescribedGroupLags{
		"g1": {Group: "g1", State: "Stable", Members: []kadm.DescribedGroupMember{{MemberID: "m"}}, Lag: kadm.GroupLag{
			"orders":   {0: {Lag: 5}, 1: {Lag: -1}},
			"payments": {0: {Lag: 7}},
		}},
		"g2": {Group: "g2", State: "Empty", Lag: kadm.GroupLag{"payments": {0: {Lag: 1}}}},
	}
	all := groupLagSummaries(lags, "")
	if len(all) != 2 || all[0].Lag != 12 || !reflect.DeepEqual(all[0].Topics, []string{"orders", "payments"}) {
		t.Fatalf("all = %+v", all)
	}
	orders := groupLagSummaries(lags, "orders")
	if len(orders) != 1 || orders[0].Group != "g1" || orders[0].Lag != 5 || orders[0].Members != 1 {
		t.Fatalf("orders = %+v", orders)
	}
}

func TestLogDirInfosSorted(t *testing.T) {
	all := kadm.DescribedAllLogDirs{
		2: {"/b": {Broker: 2, Dir: "/b", TotalBytes: 100, UsableBytes: 40, Topics: kadm.DescribedLogDirTopics{
			"t": {1: {Size: 3, OffsetLag: 1}, 0: {Size: 4}},
		}}},
		1: {"/a": {Broker: 1, Dir: "/a", Err: errors.New("offline")}},
	}
	rows := logDirInfos(all)
	if len(rows) != 2 || rows[0].Broker != 1 || rows[0].Error != "offline" {
		t.Fatalf("rows = %+v", rows)
	}
	if rows[1].Size != 7 || rows[1].Topics[0].Partitions[0].Partition != 0 || rows[1].Topics[0].Partitions[1].OffsetLag != 1 {
		t.Fatalf("broker 2 = %+v", rows[1])
	}
}

func TestACLTemplateBindings(t *testing.T) {
	consumer, err := aclTemplateBindings(ACLTemplateRequest{Kind: "consumer", Principal: "User:app", Topics: []string{"orders"}, GroupsPrefix: "app-"})
	if err != nil {
		t.Fatal(err)
	}
	var lines []string
	for _, b := range consumer {
		lines = append(lines, aclCSVLine(b))
	}
	want := []string{
		"User:app,TOPIC,LITERAL,orders,READ,ALLOW,*",
		"User:app,TOPIC,LITERAL,orders,DESCRIBE,ALLOW,*",
		"User:app,GROUP,PREFIXED,app-,READ,ALLOW,*",
		"User:app,GROUP,PREFIXED,app-,DESCRIBE,ALLOW,*",
	}
	if !reflect.DeepEqual(lines, want) {
		t.Fatalf("consumer = %v", lines)
	}
	producer, err := aclTemplateBindings(ACLTemplateRequest{Kind: "producer", Principal: "User:p", Host: "10.0.0.1", Topics: []string{"t"}, TransactionalID: "tx", Idempotent: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(producer) != 6 || producer[5].ResourceType != "CLUSTER" || producer[5].Operation != "IDEMPOTENT_WRITE" || producer[0].Host != "10.0.0.1" {
		t.Fatalf("producer = %+v", producer)
	}
	streams, err := aclTemplateBindings(ACLTemplateRequest{Kind: "streams", Principal: "User:s", InputTopics: []string{"in"}, OutputTopics: []string{"out"}, ApplicationID: "app"})
	if err != nil || len(streams) != 4 {
		t.Fatalf("streams = %+v, %v", streams, err)
	}
	for _, bad := range []ACLTemplateRequest{
		{Kind: "consumer", Principal: "app", Topics: []string{"t"}},
		{Kind: "consumer", Principal: "User:a"},
		{Kind: "nope", Principal: "User:a", Topics: []string{"t"}},
		{Kind: "streams", Principal: "User:a", InputTopics: []string{"t"}},
	} {
		if _, err := aclTemplateBindings(bad); err == nil {
			t.Errorf("expected error for %+v", bad)
		}
	}
	// 产出的每条都必须能通过 create builder 校验。
	for _, b := range append(append(consumer, producer...), streams...) {
		builder, err := aclBuilderFromACL(b, true)
		if err != nil {
			t.Fatalf("builder %v: %v", b, err)
		}
		if err := builder.ValidateCreate(); err != nil {
			t.Fatalf("validate %v: %v", b, err)
		}
	}
}

func TestACLCSVRoundTripAndDiff(t *testing.T) {
	csv := "Principal, ResourceType, PatternType, ResourceName, Operation, PermissionType, Host\r\n" +
		"User:a,topic,literal,orders,read,allow,*\n\n" +
		"User:a,TOPIC,LITERAL,orders,READ,ALLOW,*\n" + // 重复行去重
		"User:b,TRANSACTIONAL_ID,PREFIXED,tx-,DESCRIBE_CONFIGS,DENY,10.0.0.1\n"
	parsed, err := ParseACLCSV(csv)
	if err != nil {
		t.Fatal(err)
	}
	if len(parsed) != 2 || aclCSVLine(parsed[0]) != "User:a,TOPIC,LITERAL,orders,READ,ALLOW,*" {
		t.Fatalf("parsed = %+v", parsed)
	}
	out := ACLsToCSV(parsed)
	if !strings.HasPrefix(out, ACLCSVHeader+"\n") {
		t.Fatalf("csv = %q", out)
	}
	again, err := ParseACLCSV(out)
	if err != nil || !reflect.DeepEqual(again, parsed) {
		t.Fatalf("round trip = %+v, %v", again, err)
	}
	existing := []ACLBinding{parsed[0], {Principal: "User:c", ResourceType: "GROUP", PatternType: "LITERAL", ResourceName: "g", Operation: "READ", Permission: "ALLOW", Host: "*"}}
	toAdd, toDelete := diffACLs(parsed, existing)
	if len(toAdd) != 1 || toAdd[0].Principal != "User:b" || len(toDelete) != 1 || toDelete[0].Principal != "User:c" {
		t.Fatalf("diff add=%v delete=%v", toAdd, toDelete)
	}
	for _, bad := range []string{"a,b,c", "User:a,ANY,LITERAL,t,READ,ALLOW,*", "User:a,TOPIC,MATCH,t,READ,ALLOW,*", "User:a,TOPIC,LITERAL,t,ANY,ALLOW,*", "User:a,TOPIC,LITERAL, ,READ,ALLOW,*"} {
		if _, err := ParseACLCSV(bad); err == nil {
			t.Errorf("expected parse error for %q", bad)
		}
	}
}

func TestQuotaOpsAndEntity(t *testing.T) {
	current := kadm.DescribedClientQuotas{{Values: kadm.ClientQuotaValues{{Key: "producer_byte_rate", Value: 1}, {Key: "request_percentage", Value: 5}}}}
	ops := quotaOps(current, map[string]float64{"producer_byte_rate": 2048, "consumer_byte_rate": 4096})
	want := []kadm.AlterClientQuotaOp{{Key: "consumer_byte_rate", Value: 4096}, {Key: "producer_byte_rate", Value: 2048}, {Key: "request_percentage", Remove: true}}
	if !reflect.DeepEqual(ops, want) {
		t.Fatalf("ops = %+v", ops)
	}
	entity := QuotaEntity{User: strp("alice"), ClientID: strp("svc")}
	components := quotaEntityComponents(entity)
	if len(components) != 2 || components[0].Type != "user" || components[1].Type != "client-id" {
		t.Fatalf("components = %+v", components)
	}
	back := quotaEntityFromComponents(components)
	if *back.User != "alice" || *back.ClientID != "svc" || back.IP != nil {
		t.Fatalf("back = %+v", back)
	}
}

func TestHLLEstimateWithinTolerance(t *testing.T) {
	for _, n := range []int{10, 1000, 50000} {
		h := newHLL()
		for i := 0; i < n; i++ {
			h.add([]byte("key-" + strconv.Itoa(i)))
			h.add([]byte("key-" + strconv.Itoa(i))) // 重复不计
		}
		est := float64(h.estimate())
		if math.Abs(est-float64(n))/float64(n) > 0.03 {
			t.Errorf("n=%d estimate=%v", n, est)
		}
	}
}

func TestTopicAggregatorStats(t *testing.T) {
	now := time.UnixMilli(1_700_000_000_000)
	agg := newTopicAggregator(now)
	agg.partition(0)
	agg.partition(1)
	for i := 0; i < 100; i++ {
		rec := &kgo.Record{Partition: 0, Offset: int64(i), Timestamp: now.Add(-time.Duration(i) * time.Minute), Value: make([]byte, i+1)}
		if i%10 != 0 {
			rec.Key = []byte("k" + strconv.Itoa(i%5))
		}
		agg.apply(rec)
	}
	res := agg.result()
	total := res.Total
	if total.TotalMessages != 100 || total.NullKeys != 10 || total.NullValues != 0 || *total.MinOffset != 0 || *total.MaxOffset != 99 {
		t.Fatalf("total = %+v", total)
	}
	if total.ValueSize.Min != 1 || total.ValueSize.Max != 100 || total.ValueSize.Sum != 5050 || total.ValueSize.P50 != 50 {
		t.Fatalf("value size = %+v", total.ValueSize)
	}
	if total.ApproxUniqKeys < 4 || total.ApproxUniqKeys > 5 {
		t.Fatalf("uniq keys = %d", total.ApproxUniqKeys)
	}
	if len(total.HourlyCounts) < 2 {
		t.Fatalf("hourly = %+v", total.HourlyCounts)
	}
	if len(res.Partitions) != 2 || res.Partitions[1].TotalMessages != 0 || res.Partitions[1].MinOffset != nil {
		t.Fatalf("partitions = %+v", res.Partitions)
	}
}

func TestSizeAggReservoirBounded(t *testing.T) {
	var a sizeAgg
	rng := rand.New(rand.NewPCG(1, 2))
	for i := 0; i < 20000; i++ {
		a.apply(int64(i), rng)
	}
	if len(a.reservoir) != reservoirSize {
		t.Fatalf("reservoir = %d", len(a.reservoir))
	}
	s := a.stats()
	if s.P50 < 8000 || s.P50 > 12000 || s.Max != 19999 {
		t.Fatalf("stats = %+v", s)
	}
}

func TestAdminWriteGates(t *testing.T) {
	ctx := context.Background()
	newSvc := func(t *testing.T, readOnly, allowDelete bool) (*Service, *[]AuditRecord) {
		service := NewService()
		config := `{"bootstrap_servers": "127.0.0.1:1", "allow_delete": ` + boolJSON(allowDelete) + `, "read_only": ` + boolJSON(readOnly) + `}`
		if err := connectWithConfig(t, service, "gate", config, "{}"); err != nil {
			t.Fatalf("connect: %v", err)
		}
		var audits []AuditRecord
		service.Audit = func(rec AuditRecord) { audits = append(audits, rec) }
		return service, &audits
	}
	broker := int32(1)
	partition := int32(0)
	value := "1"
	writes := map[string]func(s *Service) error{
		"clone": func(s *Service) error {
			_, err := s.CloneTopic(ctx, AdminRequest{ConnectionID: "gate", Topic: "a", NewTopic: "b"})
			return err
		},
		"rf": func(s *Service) error {
			_, err := s.UpdateReplicationFactor(ctx, AdminRequest{ConnectionID: "gate", Topic: "a", ReplicationFactor: 2})
			return err
		},
		"broker-cfg": func(s *Service) error {
			_, err := s.AlterBrokerConfig(ctx, AdminRequest{ConnectionID: "gate", BrokerID: &broker, Name: "x", Value: &value})
			return err
		},
		"logdir": func(s *Service) error {
			_, err := s.MoveLogDir(ctx, AdminRequest{ConnectionID: "gate", BrokerID: &broker, Topic: "a", Partition: &partition, LogDir: "/d"})
			return err
		},
		"quota": func(s *Service) error {
			_, err := s.UpsertQuota(ctx, QuotaUpsertRequest{ConnectionID: "gate", QuotaEntity: QuotaEntity{User: strp("u")}})
			return err
		},
		"template": func(s *Service) error {
			_, err := s.CreateACLTemplate(ctx, ACLTemplateRequest{ConnectionID: "gate", Kind: "consumer", Principal: "User:a", Topics: []string{"t"}})
			return err
		},
		"recreate": func(s *Service) error {
			_, err := s.RecreateTopic(ctx, AdminRequest{ConnectionID: "gate", Topic: "a", ConfirmTopic: "a"})
			return err
		},
		"offsets-delete": func(s *Service) error {
			_, err := s.DeleteGroupOffsets(ctx, AdminRequest{ConnectionID: "gate", Group: "g", ConfirmGroup: "g", Topic: "a"})
			return err
		},
	}
	for name, call := range writes {
		t.Run(name+"/read-only", func(t *testing.T) {
			service, audits := newSvc(t, true, true)
			err := call(service)
			if err == nil || !strings.Contains(err.Error(), "read-only") {
				t.Fatalf("err = %v", err)
			}
			if len(*audits) == 0 || (*audits)[len(*audits)-1].Result != "blocked" {
				t.Fatalf("audits = %+v", *audits)
			}
		})
	}
	for _, name := range []string{"recreate", "offsets-delete"} {
		t.Run(name+"/no-delete", func(t *testing.T) {
			service, _ := newSvc(t, false, false)
			if err := writes[name](service); err == nil || !strings.Contains(err.Error(), "does not allow delete") {
				t.Fatalf("err = %v", err)
			}
		})
	}
	t.Run("recreate confirm mismatch", func(t *testing.T) {
		service, _ := newSvc(t, false, true)
		_, err := service.RecreateTopic(ctx, AdminRequest{ConnectionID: "gate", Topic: "a", ConfirmTopic: "b"})
		var paramErr *InvalidParamsError
		if !errors.As(err, &paramErr) {
			t.Fatalf("err = %v, want InvalidParamsError", err)
		}
	})
	t.Run("template dry run needs no write permission", func(t *testing.T) {
		service, _ := newSvc(t, true, false)
		out, err := service.CreateACLTemplate(ctx, ACLTemplateRequest{ConnectionID: "gate", Kind: "consumer", Principal: "User:a", Topics: []string{"t"}, DryRun: true})
		if err != nil || out["applied"] != false {
			t.Fatalf("out = %v, err = %v", out, err)
		}
	})
}

func TestTopicAnalysisStatusNone(t *testing.T) {
	service := NewService()
	status, err := service.TopicAnalysisStatus(context.Background(), AdminRequest{ConnectionID: "x", Topic: "orders"})
	if err != nil || status.State != "none" {
		t.Fatalf("status = %+v, err = %v", status, err)
	}
}

func TestSyncACLsCSVRejectsBlankContent(t *testing.T) {
	s := NewService()
	for _, content := range []string{"", "  \n"} {
		_, err := s.SyncACLsCSV(context.Background(), ACLCSVRequest{ConnectionID: "x", Content: content, DryRun: true})
		var invalid *InvalidParamsError
		if !errors.As(err, &invalid) {
			t.Fatalf("content %q: want InvalidParamsError, got %v", content, err)
		}
	}
}
