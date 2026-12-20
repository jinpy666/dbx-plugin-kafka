package kafkaconn

// admin.go：Kafbat UI 对齐的管理面扩展（docs/KAFBAT_PARITY.en.md「Admin
// milestone」）。逻辑参照 kafbat-ui v1.5 TopicsService / BrokerService /
// ConsumerGroupService 的公开行为，Go 侧用 franz-go kadm 重写，未复制源码。
//
//	kafka/cluster/stats                 集群概览（分区健康、副本统计）
//	kafka/topics/clone                  按源 topic 分区/副本/非默认配置新建
//	kafka/topics/recreate               删除后按原规格重建（critical 门禁）
//	kafka/topics/replication/update     调整副本因子（AlterPartitionAssignments）
//	kafka/topics/producers/list         活跃（幂等/事务）producer 状态
//	kafka/topics/groups                 消费该 topic 的消费组与 lag
//	kafka/groups/lag                    全部消费组 lag 概要
//	kafka/groups/offsets/delete         删除组在某 topic 上的已提交 offset
//	kafka/brokers/config/alter          broker 动态配置增量修改
//	kafka/brokers/logdirs               log dir 用量
//	kafka/brokers/logdirs/move          分区副本迁移到同 broker 另一 log dir

import (
	"context"
	"errors"
	"sort"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// --- 请求/响应 ---

// AdminRequest 是本文件方法族的统一请求体（各方法只读取自己需要的字段）。
type AdminRequest struct {
	ConnectionID      string   `json:"connectionId"`
	Topic             string   `json:"topic,omitempty"`
	NewTopic          string   `json:"newTopic,omitempty"`
	ConfirmTopic      string   `json:"confirmTopic,omitempty"`
	Partitions        int32    `json:"partitions,omitempty"`
	ReplicationFactor int16    `json:"replicationFactor,omitempty"`
	Group             string   `json:"group,omitempty"`
	ConfirmGroup      string   `json:"confirmGroup,omitempty"`
	BrokerID          *int32   `json:"brokerId,omitempty"`
	BrokerIDs         []int32  `json:"brokerIds,omitempty"`
	Name              string   `json:"name,omitempty"`
	Value             *string  `json:"value,omitempty"`
	Partition         *int32   `json:"partition,omitempty"`
	LogDir            string   `json:"logDir,omitempty"`
	Topics            []string `json:"topics,omitempty"`
	Source            string   `json:"source,omitempty"`
}

// ClusterStats 对应 kafka/cluster/stats。
type ClusterStats struct {
	ClusterID                 string               `json:"clusterId,omitempty"`
	Controller                int32                `json:"controller"`
	BrokerCount               int                  `json:"brokerCount"`
	TopicCount                int                  `json:"topicCount"`
	InternalTopicCount        int                  `json:"internalTopicCount"`
	PartitionCount            int                  `json:"partitionCount"`
	OnlinePartitionCount      int                  `json:"onlinePartitionCount"`
	OfflinePartitionCount     int                  `json:"offlinePartitionCount"`
	UnderReplicatedPartitions int                  `json:"underReplicatedPartitions"`
	ReplicaCount              int                  `json:"replicaCount"`
	InSyncReplicaCount        int                  `json:"inSyncReplicaCount"`
	OutOfSyncReplicaCount     int                  `json:"outOfSyncReplicaCount"`
	Brokers                   []ClusterBrokerStats `json:"brokers"`
}

// ClusterBrokerStats 单 broker 的分区分布（leader/副本数）。
type ClusterBrokerStats struct {
	NodeID      int32   `json:"nodeId"`
	Host        string  `json:"host"`
	Port        int32   `json:"port"`
	Rack        string  `json:"rack,omitempty"`
	Controller  bool    `json:"controller,omitempty"`
	Leaders     int     `json:"leaders"`
	Replicas    int     `json:"replicas"`
	OutOfSync   int     `json:"outOfSync"`
	LeaderSkew  float64 `json:"leaderSkew"`
	ReplicaSkew float64 `json:"replicaSkew"`
}

// TopicCloneResult 对应 kafka/topics/clone 与 kafka/topics/recreate。
type TopicCloneResult struct {
	Topic             string            `json:"topic"`
	Partitions        int32             `json:"partitions"`
	ReplicationFactor int16             `json:"replicationFactor"`
	Config            map[string]string `json:"config"`
}

// ReplicaAssignment 单分区目标副本列表。
type ReplicaAssignment struct {
	Partition int32   `json:"partition"`
	Replicas  []int32 `json:"replicas"`
	Error     string  `json:"error,omitempty"`
}

// ReplicationUpdateResult 对应 kafka/topics/replication/update。
type ReplicationUpdateResult struct {
	Topic             string              `json:"topic"`
	ReplicationFactor int16               `json:"replicationFactor"`
	Assignments       []ReplicaAssignment `json:"assignments"`
}

// ActiveProducer 一个活跃 producer 状态行。
type ActiveProducer struct {
	Partition             int32 `json:"partition"`
	Leader                int32 `json:"leader"`
	ProducerID            int64 `json:"producerId"`
	ProducerEpoch         int16 `json:"producerEpoch"`
	LastSequence          int32 `json:"lastSequence"`
	LastTimestamp         int64 `json:"lastTimestamp"`
	CoordinatorEpoch      int32 `json:"coordinatorEpoch"`
	CurrentTxnStartOffset int64 `json:"currentTxnStartOffset"`
}

// PartitionError 分区级错误行。
type PartitionError struct {
	Partition int32  `json:"partition"`
	Error     string `json:"error"`
}

// GroupLagSummary 消费组 lag 概要（kafka/groups/lag 与 kafka/topics/groups）。
type GroupLagSummary struct {
	Group       string   `json:"group"`
	State       string   `json:"state,omitempty"`
	Coordinator int32    `json:"coordinator"`
	Members     int      `json:"members"`
	Topics      []string `json:"topics"`
	Lag         int64    `json:"lag"`
	Error       string   `json:"error,omitempty"`
}

// OffsetDeleteRow 对应 kafka/groups/offsets/delete 的分区结果。
type OffsetDeleteRow struct {
	Partition int32  `json:"partition"`
	OK        bool   `json:"ok"`
	Error     string `json:"error,omitempty"`
}

// LogDirInfo 对应 kafka/brokers/logdirs 的一行。
type LogDirInfo struct {
	Broker      int32         `json:"broker"`
	Dir         string        `json:"dir"`
	Error       string        `json:"error,omitempty"`
	Size        int64         `json:"size"`
	TotalBytes  int64         `json:"totalBytes"`
	UsableBytes int64         `json:"usableBytes"`
	Topics      []LogDirTopic `json:"topics"`
}

// LogDirTopic log dir 中一个 topic 的用量。
type LogDirTopic struct {
	Topic      string            `json:"topic"`
	Size       int64             `json:"size"`
	Partitions []LogDirPartition `json:"partitions"`
}

// LogDirPartition log dir 中一个分区副本的用量。
type LogDirPartition struct {
	Partition int32 `json:"partition"`
	Size      int64 `json:"size"`
	OffsetLag int64 `json:"offsetLag"`
	IsFuture  bool  `json:"isFuture,omitempty"`
}

// --- 集群概览 ---

// ClusterStats 实现 kafka/cluster/stats（一次 Metadata 请求聚合；不拨额外 RPC）。
func (s *Service) ClusterStats(ctx context.Context, req AdminRequest) (*ClusterStats, error) {
	var result *ClusterStats
	err := s.withAdmin(req.ConnectionID, func(client *kgo.Client) error {
		admin := kadm.NewClient(client)
		cctx, cancel := context.WithTimeout(ctx, adminTimeout)
		defer cancel()
		meta, err := admin.Metadata(cctx)
		if err != nil {
			return err
		}
		result = clusterStatsFromMetadata(meta)
		return nil
	})
	return result, err
}

// clusterStatsFromMetadata 纯函数：Metadata → 概览（便于离线单测）。
func clusterStatsFromMetadata(meta kadm.Metadata) *ClusterStats {
	stats := &ClusterStats{ClusterID: meta.Cluster, Controller: meta.Controller, BrokerCount: len(meta.Brokers)}
	perBroker := map[int32]*ClusterBrokerStats{}
	for _, broker := range meta.Brokers {
		perBroker[broker.NodeID] = &ClusterBrokerStats{
			NodeID: broker.NodeID, Host: broker.Host, Port: broker.Port, Rack: deref(broker.Rack),
			Controller: broker.NodeID == meta.Controller,
		}
	}
	for _, topic := range meta.Topics {
		if topic.Err != nil {
			continue
		}
		if topic.IsInternal {
			stats.InternalTopicCount++
		} else {
			stats.TopicCount++
		}
		for _, partition := range topic.Partitions {
			stats.PartitionCount++
			if partition.Leader < 0 || errors.Is(partition.Err, kerr.LeaderNotAvailable) {
				stats.OfflinePartitionCount++
			} else {
				stats.OnlinePartitionCount++
				if b := perBroker[partition.Leader]; b != nil {
					b.Leaders++
				}
			}
			isr := map[int32]bool{}
			for _, id := range partition.ISR {
				isr[id] = true
			}
			if len(partition.ISR) < len(partition.Replicas) {
				stats.UnderReplicatedPartitions++
			}
			for _, id := range partition.Replicas {
				stats.ReplicaCount++
				b := perBroker[id]
				if b != nil {
					b.Replicas++
				}
				if isr[id] {
					stats.InSyncReplicaCount++
				} else {
					stats.OutOfSyncReplicaCount++
					if b != nil {
						b.OutOfSync++
					}
				}
			}
		}
	}
	stats.Brokers = make([]ClusterBrokerStats, 0, len(perBroker))
	brokerCount := float64(len(perBroker))
	for _, b := range perBroker {
		if brokerCount > 0 && stats.OnlinePartitionCount > 0 {
			b.LeaderSkew = skewPercent(float64(b.Leaders), float64(stats.OnlinePartitionCount)/brokerCount)
		}
		if brokerCount > 0 && stats.ReplicaCount > 0 {
			b.ReplicaSkew = skewPercent(float64(b.Replicas), float64(stats.ReplicaCount)/brokerCount)
		}
		stats.Brokers = append(stats.Brokers, *b)
	}
	sort.Slice(stats.Brokers, func(i, j int) bool { return stats.Brokers[i].NodeID < stats.Brokers[j].NodeID })
	return stats
}

// skewPercent 与均值的偏差百分比（kafbat broker 列表「skew」同义），保留一位小数。
func skewPercent(actual, avg float64) float64 {
	if avg == 0 {
		return 0
	}
	v := (actual - avg) / avg * 100
	return float64(int64(v*10)) / 10
}

// --- topic 规格读取（clone/recreate/replication 共用） ---

type topicSpec struct {
	partitions int32
	rf         int16
	assignment map[int32][]int32 // partition → replicas（首位为 preferred leader）
	config     map[string]string // 非默认（topic 级动态）配置
}

func loadTopicSpec(ctx context.Context, admin *kadm.Client, topic string) (*topicSpec, error) {
	details, err := admin.ListTopics(ctx, topic)
	if err != nil {
		return nil, err
	}
	detail, ok := details[topic]
	if !ok {
		return nil, errf("topic %q not found", topic)
	}
	if detail.Err != nil {
		return nil, detail.Err
	}
	spec := &topicSpec{partitions: int32(len(detail.Partitions)), assignment: map[int32][]int32{}}
	for _, partition := range detail.Partitions {
		replicas := append([]int32(nil), partition.Replicas...)
		spec.assignment[partition.Partition] = replicas
		if int16(len(replicas)) > spec.rf {
			spec.rf = int16(len(replicas))
		}
	}
	configs, err := admin.DescribeTopicConfigs(ctx, topic)
	if err != nil {
		return nil, err
	}
	spec.config = map[string]string{}
	for _, rc := range configs {
		if rc.Err != nil {
			return nil, rc.Err
		}
		for _, config := range rc.Configs {
			if config.Source == kmsg.ConfigSourceDynamicTopicConfig && config.Value != nil && !config.Sensitive {
				spec.config[config.Key] = *config.Value
			}
		}
	}
	return spec, nil
}

func configPointers(config map[string]string) map[string]*string {
	out := make(map[string]*string, len(config))
	for key, value := range config {
		v := value
		out[key] = &v
	}
	return out
}

// --- topics/clone ---

// CloneTopic 实现 kafka/topics/clone：新 topic 复用源 topic 的分区数、副本因子
// 与 topic 级动态配置（只复制规格，不复制消息——与 kafbat 一致）。partitions/
// replicationFactor 可选覆盖。
func (s *Service) CloneTopic(ctx context.Context, req AdminRequest) (*TopicCloneResult, error) {
	source := trimSpace(req.Topic)
	target := trimSpace(req.NewTopic)
	if err := ensureWriteAllowed(s.profileOf(req.ConnectionID), "topics/clone"); err != nil {
		s.emitAuditSource(req.Source, req.ConnectionID, "topics-clone", source+"->"+target, "blocked", err.Error())
		return nil, err
	}
	if source == "" || target == "" {
		return nil, &InvalidParamsError{Msg: "topic and newTopic are required"}
	}
	if source == target {
		return nil, &InvalidParamsError{Msg: "newTopic must differ from topic"}
	}
	var result *TopicCloneResult
	err := s.withAdmin(req.ConnectionID, func(client *kgo.Client) error {
		admin := kadm.NewClient(client)
		cctx, cancel := context.WithTimeout(ctx, adminTimeout)
		defer cancel()
		spec, err := loadTopicSpec(cctx, admin, source)
		if err != nil {
			return err
		}
		partitions, rf := spec.partitions, spec.rf
		if req.Partitions > 0 {
			partitions = req.Partitions
		}
		if req.ReplicationFactor > 0 {
			rf = req.ReplicationFactor
		}
		resp, err := admin.CreateTopic(cctx, partitions, rf, configPointers(spec.config), target)
		if err != nil {
			return err
		}
		if resp.Err != nil {
			return topicErr(resp.Err, resp.ErrMessage)
		}
		result = &TopicCloneResult{Topic: target, Partitions: partitions, ReplicationFactor: rf, Config: spec.config}
		return nil
	})
	if err != nil {
		s.emitAuditSource(req.Source, req.ConnectionID, "topics-clone", source+"->"+target, "error", err.Error())
		return nil, err
	}
	s.emitAuditSource(req.Source, req.ConnectionID, "topics-clone", source+"->"+target, "success", "")
	return result, nil
}

func topicErr(err error, message string) error {
	if message != "" {
		return errf("%v: %s", err, message)
	}
	return err
}

// --- topics/recreate ---

// recreateWait 删除后重建的最长等待（broker 异步删除，期间 CreateTopic 报
// TOPIC_ALREADY_EXISTS；kafbat 默认 15×1s，这里取 30s 给 KRaft 大 topic 留余量）。
var recreateWait = 30 * time.Second

// recreateReadyWait / recreateReadyPoll 重建成功后确认「新 topic 已可用」的预算
// 与间隔：CreateTopics 返回时 controller 只承诺已受理，broker 侧分区日志创建与
// leader 选举仍在进行，此刻的 describe / offsets 会答 UNKNOWN_TOPIC_OR_PARTITION。
var (
	recreateReadyWait = 10 * time.Second
	recreateReadyPoll = 100 * time.Millisecond
)

// forgetTopics 在 topic 被删除（或删除重建、换了 topic ID）后，清掉该连接上长驻
// client 对它的全部记忆：
//   - 共享 admin client：kadm 按 topic 名缓存元数据（**含错误应答**）达
//     MetadataMinAge（默认 5s）。过渡期里任一次 describe/offsets 拿到
//     UNKNOWN_TOPIC_OR_PARTITION 都会被随后的调用原样复用 5s；
//   - 消费池：见 consumePoolForgetTopics。
//
// 一次性 produce / consume 与 topic 分析用的 per-request client 用完即关，无需处理；
// 流式会话按既有熔断逻辑报错停止（kafka/stream/error）。
func (s *Service) forgetTopics(connectionID string, client *kgo.Client, topics ...string) {
	client.PurgeTopicsFromClient(topics...)
	s.consumePoolForgetTopics(connectionID, topics)
}

// awaitTopicReady 轮询到刚建好的 topic 对后续调用立即可用，或预算耗尽（返回最后
// 观察到的未就绪原因，调用方决定是否算失败）。每轮用**不经缓存**的全量 Metadata
// 请求取 broker 当前的真实状态；它的应答会顺带刷新共享 client 的元数据缓存（旧
// topic ID 的条目被新条目覆盖、全量快照时间戳被刷新），所以返回后 describe、
// offsets/list、topics/list 立刻看到的是新 topic。
func awaitTopicReady(ctx context.Context, client *kgo.Client, admin *kadm.Client, topic string, partitions int32, budget time.Duration) error {
	deadline := time.Now().Add(budget)
	for {
		meta, err := client.Request(ctx, kmsg.NewPtrMetadataRequest())
		var offsets kadm.ListedOffsets
		if err == nil {
			offsets, err = admin.ListEndOffsets(ctx, topic)
		}
		problem := err
		if err == nil {
			problem = topicReadyProblem(meta.(*kmsg.MetadataResponse), topic, partitions, offsets)
		}
		if problem == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return problem
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(recreateReadyPoll):
		}
	}
}

// topicReadyProblem 纯函数：一次 Metadata + ListEndOffsets 快照 → 新建/重建的
// topic 是否已可用。返回首个未就绪原因（nil = 可用）。判定：元数据列出全部
// partitions 个分区、各有 leader 且无分区错误；每个分区都能答出 end offset。
func topicReadyProblem(meta *kmsg.MetadataResponse, topic string, partitions int32, offsets kadm.ListedOffsets) error {
	for i := range meta.Topics {
		detail := &meta.Topics[i]
		if detail.Topic == nil || *detail.Topic != topic {
			continue
		}
		if err := kerr.ErrorForCode(detail.ErrorCode); err != nil {
			return err
		}
		if int32(len(detail.Partitions)) != partitions {
			return errf("metadata lists %d of %d partitions", len(detail.Partitions), partitions)
		}
		for _, partition := range detail.Partitions {
			if err := kerr.ErrorForCode(partition.ErrorCode); err != nil {
				return err
			}
			if partition.Leader < 0 {
				return kerr.LeaderNotAvailable
			}
		}
		if int32(len(offsets[topic])) != partitions {
			return errf("offsets listed for %d of %d partitions", len(offsets[topic]), partitions)
		}
		for _, offset := range offsets[topic] {
			if offset.Err != nil {
				return offset.Err
			}
		}
		return nil
	}
	return kerr.UnknownTopicOrPartition
}

// RecreateTopic 实现 kafka/topics/recreate：清空 topic 的另一种方式——删除后
// 按原分区数、副本因子、动态配置重建。critical 门禁与 topics/delete 同级。
func (s *Service) RecreateTopic(ctx context.Context, req AdminRequest) (*TopicCloneResult, error) {
	topic := trimSpace(req.Topic)
	if err := ensureDeleteAllowed(s.profileOf(req.ConnectionID), "topics/recreate"); err != nil {
		s.emitAuditSource(req.Source, req.ConnectionID, "topics-recreate", topic, "blocked", err.Error())
		return nil, err
	}
	if topic == "" {
		return nil, &InvalidParamsError{Msg: "topic is required"}
	}
	if err := ensureTopicDeleteConfirm(TopicsDeleteRequest{Topics: []string{topic}, ConfirmTopic: req.ConfirmTopic}); err != nil {
		s.emitAuditSource(req.Source, req.ConnectionID, "topics-recreate", topic, "blocked", err.Error())
		return nil, err
	}
	var result *TopicCloneResult
	err := s.withAdmin(req.ConnectionID, func(client *kgo.Client) error {
		admin := kadm.NewClient(client)
		cctx, cancel := context.WithTimeout(ctx, adminTimeout+recreateWait)
		defer cancel()
		spec, err := loadTopicSpec(cctx, admin, topic)
		if err != nil {
			return err
		}
		deleted, err := admin.DeleteTopics(cctx, topic)
		if err != nil {
			return err
		}
		for _, resp := range deleted {
			if resp.Err != nil {
				return topicErr(resp.Err, resp.ErrMessage)
			}
		}
		// 旧 topic（连同其 topic ID）已不存在：共享 client 上的陈旧记忆立即失效，
		// 不等重建结果——重建失败时它们同样是陈旧的。
		s.forgetTopics(req.ConnectionID, client, topic)
		deadline := time.Now().Add(recreateWait)
		for {
			resp, err := admin.CreateTopic(cctx, spec.partitions, spec.rf, configPointers(spec.config), topic)
			if err == nil && resp.Err == nil {
				break
			}
			retryable := err == nil && errors.Is(resp.Err, kerr.TopicAlreadyExists)
			if !retryable || time.Now().After(deadline) {
				if err != nil {
					return errf("topic %q was deleted but could not be recreated: %v", topic, err)
				}
				return errf("topic %q was deleted but could not be recreated: %v", topic, topicErr(resp.Err, resp.ErrMessage))
			}
			select {
			case <-cctx.Done():
				return errf("topic %q was deleted but recreation timed out", topic)
			case <-time.After(time.Second):
			}
		}
		// CreateTopics 成功不等于分区已就绪：确认新 topic 对后续 describe / offsets
		// 立即可用再返回，不把 broker 的过渡态泄漏给调用方。
		if err := awaitTopicReady(cctx, client, admin, topic, spec.partitions, recreateReadyWait); err != nil {
			return errf("topic %q was recreated but is not fully available yet: %v", topic, err)
		}
		result = &TopicCloneResult{Topic: topic, Partitions: spec.partitions, ReplicationFactor: spec.rf, Config: spec.config}
		return nil
	})
	if err != nil {
		s.emitAuditSource(req.Source, req.ConnectionID, "topics-recreate", topic, "error", err.Error())
		return nil, err
	}
	s.emitAuditSource(req.Source, req.ConnectionID, "topics-recreate", topic, "success", sprintf("partitions=%d rf=%d", result.Partitions, result.ReplicationFactor))
	return result, nil
}

// --- topics/replication/update ---

// UpdateReplicationFactor 实现 kafka/topics/replication/update：按 broker
// 负载为每个分区增删副本，提交 AlterPartitionAssignments（需 Kafka 2.4+）。
// 数据迁移由 broker 异步完成；结果返回提交的目标副本列表。
func (s *Service) UpdateReplicationFactor(ctx context.Context, req AdminRequest) (*ReplicationUpdateResult, error) {
	topic := trimSpace(req.Topic)
	if err := ensureWriteAllowed(s.profileOf(req.ConnectionID), "topics/replication/update"); err != nil {
		s.emitAuditSource(req.Source, req.ConnectionID, "topics-replication-update", topic, "blocked", err.Error())
		return nil, err
	}
	if topic == "" {
		return nil, &InvalidParamsError{Msg: "topic is required"}
	}
	if req.ReplicationFactor < 1 {
		return nil, &InvalidParamsError{Msg: "replicationFactor must be at least 1"}
	}
	var result *ReplicationUpdateResult
	err := s.withAdmin(req.ConnectionID, func(client *kgo.Client) error {
		admin := kadm.NewClient(client)
		cctx, cancel := context.WithTimeout(ctx, adminTimeout)
		defer cancel()
		brokers, err := admin.ListBrokers(cctx)
		if err != nil {
			return err
		}
		online := brokers.NodeIDs()
		if int(req.ReplicationFactor) > len(online) {
			return &InvalidParamsError{Msg: sprintf("replicationFactor %d exceeds broker count %d", req.ReplicationFactor, len(online))}
		}
		details, err := admin.ListTopics(cctx)
		if err != nil {
			return err
		}
		detail, ok := details[topic]
		if !ok {
			return errf("topic %q not found", topic)
		}
		current := map[int32][]int32{}
		currentRF := 0
		for _, partition := range detail.Partitions {
			current[partition.Partition] = append([]int32(nil), partition.Replicas...)
			if len(partition.Replicas) > currentRF {
				currentRF = len(partition.Replicas)
			}
		}
		if currentRF == int(req.ReplicationFactor) {
			return &InvalidParamsError{Msg: sprintf("topic already has replicationFactor %d", currentRF)}
		}
		// broker 负载：全部 topic 的副本数（kafbat 同义：按集群总副本分布挑选）。
		usage := map[int32]int{}
		for _, id := range online {
			usage[id] = 0
		}
		for _, d := range details {
			for _, partition := range d.Partitions {
				for _, id := range partition.Replicas {
					if _, ok := usage[id]; ok {
						usage[id]++
					}
				}
			}
		}
		target := planReplicaAssignment(current, usage, int(req.ReplicationFactor))
		var assign kadm.AlterPartitionAssignmentsReq
		for partition, replicas := range target {
			assign.Assign(topic, partition, replicas)
		}
		responses, err := admin.AlterPartitionAssignments(cctx, assign)
		if err != nil {
			return err
		}
		result = &ReplicationUpdateResult{Topic: topic, ReplicationFactor: req.ReplicationFactor, Assignments: make([]ReplicaAssignment, 0, len(target))}
		for partition, replicas := range target {
			row := ReplicaAssignment{Partition: partition, Replicas: replicas}
			if resp, ok := responses[topic][partition]; ok && resp.Err != nil {
				row.Error = topicErr(resp.Err, resp.ErrMessage).Error()
			}
			result.Assignments = append(result.Assignments, row)
		}
		sort.Slice(result.Assignments, func(i, j int) bool { return result.Assignments[i].Partition < result.Assignments[j].Partition })
		return nil
	})
	if err != nil {
		s.emitAuditSource(req.Source, req.ConnectionID, "topics-replication-update", topic, "error", err.Error())
		return nil, err
	}
	s.emitAuditSource(req.Source, req.ConnectionID, "topics-replication-update", topic, "success", sprintf("rf=%d", req.ReplicationFactor))
	return result, nil
}

// planReplicaAssignment 纯函数：按 broker 负载为每个分区调整副本到目标数。
// 增加：挑负载最低且未持有该分区的在线 broker；减少：保留 preferred leader
// （首位），从负载最高的其余副本开始移除。离线 broker 先被剔除。负载随分配
// 实时更新，保证分区间均衡；同负载按 broker id 升序，结果稳定。
func planReplicaAssignment(current map[int32][]int32, usage map[int32]int, rf int) map[int32][]int32 {
	partitions := make([]int32, 0, len(current))
	for p := range current {
		partitions = append(partitions, p)
	}
	sort.Slice(partitions, func(i, j int) bool { return partitions[i] < partitions[j] })
	load := map[int32]int{}
	for id, n := range usage {
		load[id] = n
	}
	out := map[int32][]int32{}
	for _, p := range partitions {
		replicas := make([]int32, 0, rf)
		for _, id := range current[p] {
			if _, online := load[id]; online {
				replicas = append(replicas, id)
			}
		}
		for len(replicas) < rf {
			best, found := int32(0), false
			for id, n := range load {
				if containsInt32(replicas, id) {
					continue
				}
				if !found || n < load[best] || (n == load[best] && id < best) {
					best, found = id, true
				}
			}
			if !found {
				break
			}
			replicas = append(replicas, best)
			load[best]++
		}
		for len(replicas) > rf {
			worst := -1
			for i := 1; i < len(replicas); i++ {
				if worst < 0 || load[replicas[i]] > load[replicas[worst]] || (load[replicas[i]] == load[replicas[worst]] && replicas[i] > replicas[worst]) {
					worst = i
				}
			}
			if worst < 0 {
				break
			}
			load[replicas[worst]]--
			replicas = append(replicas[:worst], replicas[worst+1:]...)
		}
		out[p] = replicas
	}
	return out
}

func containsInt32(values []int32, v int32) bool {
	for _, x := range values {
		if x == v {
			return true
		}
	}
	return false
}

// --- topics/producers/list ---

// ListActiveProducers 实现 kafka/topics/producers/list（DescribeProducers，
// Kafka 2.8+；KIP-664）。分区级错误逐行返回，不让单分区失败吞掉整体结果。
func (s *Service) ListActiveProducers(ctx context.Context, req AdminRequest) (map[string]any, error) {
	topic := trimSpace(req.Topic)
	if topic == "" {
		return nil, &InvalidParamsError{Msg: "topic is required"}
	}
	producers := []ActiveProducer{}
	partitionErrors := []PartitionError{}
	err := s.withAdmin(req.ConnectionID, func(client *kgo.Client) error {
		admin := kadm.NewClient(client)
		cctx, cancel := context.WithTimeout(ctx, adminTimeout)
		defer cancel()
		details, err := admin.ListTopics(cctx, topic)
		if err != nil {
			return err
		}
		detail, ok := details[topic]
		if !ok || detail.Err != nil {
			return errf("topic %q not found", topic)
		}
		described, err := admin.DescribeProducers(cctx, kadm.TopicsSet{topic: partitionSet(detail)})
		if err != nil {
			return err
		}
		for _, partition := range described[topic].Partitions.Sorted() {
			if partition.Err != nil {
				partitionErrors = append(partitionErrors, PartitionError{Partition: partition.Partition, Error: topicErr(partition.Err, partition.ErrMessage).Error()})
				continue
			}
			for _, p := range partition.ActiveProducers.Sorted() {
				producers = append(producers, ActiveProducer{
					Partition: p.Partition, Leader: p.Leader, ProducerID: p.ProducerID, ProducerEpoch: p.ProducerEpoch,
					LastSequence: p.LastSequence, LastTimestamp: p.LastTimestamp, CoordinatorEpoch: p.CoordinatorEpoch,
					CurrentTxnStartOffset: p.CurrentTxnStartOffset,
				})
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return map[string]any{"producers": producers, "errors": partitionErrors}, nil
}

func partitionSet(detail kadm.TopicDetail) map[int32]struct{} {
	set := make(map[int32]struct{}, len(detail.Partitions))
	for p := range detail.Partitions {
		set[p] = struct{}{}
	}
	return set
}

// --- 消费组 lag ---

// groupLagSummaries 计算消费组 lag 概要；topic 非空时只保留消费该 topic 的组，
// 且 lag/topics 只统计该 topic。
func groupLagSummaries(lags kadm.DescribedGroupLags, topic string) []GroupLagSummary {
	out := []GroupLagSummary{}
	for _, lag := range lags.Sorted() {
		row := GroupLagSummary{Group: lag.Group, State: lag.State, Coordinator: lag.Coordinator.NodeID, Members: len(lag.Members), Topics: []string{}}
		if err := lag.Error(); err != nil {
			row.Error = err.Error()
		}
		matched := topic == ""
		for t, partitions := range lag.Lag {
			if topic != "" && t != topic {
				continue
			}
			matched = true
			row.Topics = append(row.Topics, t)
			for _, member := range partitions {
				if member.Lag > 0 {
					row.Lag += member.Lag
				}
			}
		}
		if !matched {
			continue
		}
		sort.Strings(row.Topics)
		out = append(out, row)
	}
	return out
}

// GroupsLag 实现 kafka/groups/lag（全部消费组的 lag/成员/topic 概要）。
func (s *Service) GroupsLag(ctx context.Context, req AdminRequest) (map[string]any, error) {
	return s.groupsLag(ctx, req.ConnectionID, "")
}

// TopicGroups 实现 kafka/topics/groups（消费该 topic 的组；kafbat
// getTopicConsumerGroups 同义）。
func (s *Service) TopicGroups(ctx context.Context, req AdminRequest) (map[string]any, error) {
	topic := trimSpace(req.Topic)
	if topic == "" {
		return nil, &InvalidParamsError{Msg: "topic is required"}
	}
	return s.groupsLag(ctx, req.ConnectionID, topic)
}

func (s *Service) groupsLag(ctx context.Context, connectionID, topic string) (map[string]any, error) {
	var rows []GroupLagSummary
	err := s.withAdmin(connectionID, func(client *kgo.Client) error {
		admin := kadm.NewClient(client)
		cctx, cancel := context.WithTimeout(ctx, adminTimeout)
		defer cancel()
		listed, err := admin.ListGroups(cctx)
		if err != nil {
			return err
		}
		groups := listed.Groups()
		if len(groups) == 0 {
			rows = []GroupLagSummary{}
			return nil
		}
		lags, err := admin.Lag(cctx, groups...)
		if err != nil {
			return err
		}
		rows = groupLagSummaries(lags, topic)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return map[string]any{"groups": rows}, nil
}

// --- groups/offsets/delete ---

// DeleteGroupOffsets 实现 kafka/groups/offsets/delete：删除组在某 topic 全部
// 分区上的已提交 offset（OffsetDelete，Kafka 2.4+；组须无活跃成员订阅该 topic）。
func (s *Service) DeleteGroupOffsets(ctx context.Context, req AdminRequest) (map[string]any, error) {
	group := trimSpace(req.Group)
	topic := trimSpace(req.Topic)
	target := group + "/" + topic
	if err := ensureDeleteAllowed(s.profileOf(req.ConnectionID), "groups/offsets/delete"); err != nil {
		s.emitAuditSource(req.Source, req.ConnectionID, "groups-offsets-delete", target, "blocked", err.Error())
		return nil, err
	}
	if group == "" || topic == "" {
		return nil, &InvalidParamsError{Msg: "group and topic are required"}
	}
	if err := ensureGroupDeleteConfirm(GroupDeleteRequest{Group: group, ConfirmGroup: req.ConfirmGroup}); err != nil {
		s.emitAuditSource(req.Source, req.ConnectionID, "groups-offsets-delete", target, "blocked", err.Error())
		return nil, err
	}
	rows := []OffsetDeleteRow{}
	err := s.withAdmin(req.ConnectionID, func(client *kgo.Client) error {
		admin := kadm.NewClient(client)
		cctx, cancel := context.WithTimeout(ctx, adminTimeout)
		defer cancel()
		details, err := admin.ListTopics(cctx, topic)
		if err != nil {
			return err
		}
		detail, ok := details[topic]
		if !ok || detail.Err != nil {
			return errf("topic %q not found", topic)
		}
		responses, err := admin.DeleteOffsets(cctx, group, kadm.TopicsSet{topic: partitionSet(detail)})
		if err != nil {
			return err
		}
		for partition, perr := range responses[topic] {
			row := OffsetDeleteRow{Partition: partition, OK: perr == nil}
			if perr != nil {
				row.Error = perr.Error()
			}
			rows = append(rows, row)
		}
		sort.Slice(rows, func(i, j int) bool { return rows[i].Partition < rows[j].Partition })
		return nil
	})
	if err != nil {
		s.emitAuditSource(req.Source, req.ConnectionID, "groups-offsets-delete", target, "error", err.Error())
		return nil, err
	}
	s.emitAuditSource(req.Source, req.ConnectionID, "groups-offsets-delete", target, "success", sprintf("partitions=%d", len(rows)))
	return map[string]any{"rows": rows}, nil
}

// --- brokers/config/alter ---

// AlterBrokerConfig 实现 kafka/brokers/config/alter（IncrementalAlterConfigs；
// value 为 null 时删除该动态配置回落默认值）。brokerId 缺省 = 集群级默认
// （所有 broker 共享的 cluster-wide 动态配置）。
func (s *Service) AlterBrokerConfig(ctx context.Context, req AdminRequest) (map[string]any, error) {
	name := trimSpace(req.Name)
	target := "cluster-default/" + name
	if req.BrokerID != nil {
		target = sprintf("%d/%s", *req.BrokerID, name)
	}
	if err := ensureWriteAllowed(s.profileOf(req.ConnectionID), "brokers/config/alter"); err != nil {
		s.emitAuditSource(req.Source, req.ConnectionID, "brokers-config-alter", target, "blocked", err.Error())
		return nil, err
	}
	if name == "" {
		return nil, &InvalidParamsError{Msg: "name is required"}
	}
	op := kadm.AlterConfig{Op: kadm.SetConfig, Name: name, Value: req.Value}
	if req.Value == nil {
		op.Op = kadm.DeleteConfig
	}
	err := s.withAdmin(req.ConnectionID, func(client *kgo.Client) error {
		admin := kadm.NewClient(client)
		cctx, cancel := context.WithTimeout(ctx, adminTimeout)
		defer cancel()
		var brokers []int32
		if req.BrokerID != nil {
			brokers = []int32{*req.BrokerID}
		}
		responses, err := admin.AlterBrokerConfigs(cctx, []kadm.AlterConfig{op}, brokers...)
		if err != nil {
			return err
		}
		for _, resp := range responses {
			if resp.Err != nil {
				return topicErr(resp.Err, resp.ErrMessage)
			}
		}
		return nil
	})
	if err != nil {
		s.emitAuditSource(req.Source, req.ConnectionID, "brokers-config-alter", target, "error", err.Error())
		return nil, err
	}
	// value 不进审计：broker 配置可能含密钥（listener 密码等）。
	s.emitAuditSource(req.Source, req.ConnectionID, "brokers-config-alter", target, "success", "")
	return map[string]any{"success": true}, nil
}

// --- brokers/logdirs ---

// ListLogDirs 实现 kafka/brokers/logdirs（DescribeLogDirs；brokerIds 为空 = 全部）。
func (s *Service) ListLogDirs(ctx context.Context, req AdminRequest) (map[string]any, error) {
	dirs := []LogDirInfo{}
	err := s.withAdmin(req.ConnectionID, func(client *kgo.Client) error {
		admin := kadm.NewClient(client)
		cctx, cancel := context.WithTimeout(ctx, adminTimeout)
		defer cancel()
		var all kadm.DescribedAllLogDirs
		if len(req.BrokerIDs) == 0 {
			described, err := admin.DescribeAllLogDirs(cctx, nil)
			if err != nil {
				return err
			}
			all = described
		} else {
			all = kadm.DescribedAllLogDirs{}
			for _, id := range req.BrokerIDs {
				described, err := admin.DescribeBrokerLogDirs(cctx, id, nil)
				if err != nil {
					return err
				}
				all[id] = described
			}
		}
		dirs = logDirInfos(all)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return map[string]any{"logDirs": dirs}, nil
}

// logDirInfos 纯函数：kadm 描述 → 稳定排序的行（broker/dir/topic/partition 升序）。
func logDirInfos(all kadm.DescribedAllLogDirs) []LogDirInfo {
	out := []LogDirInfo{}
	for broker, dirs := range all {
		for name, dir := range dirs {
			info := LogDirInfo{Broker: broker, Dir: name, TotalBytes: dir.TotalBytes, UsableBytes: dir.UsableBytes, Topics: []LogDirTopic{}}
			if dir.Err != nil {
				info.Error = dir.Err.Error()
			}
			for topic, partitions := range dir.Topics {
				row := LogDirTopic{Topic: topic, Partitions: []LogDirPartition{}}
				for p, partition := range partitions {
					row.Size += partition.Size
					row.Partitions = append(row.Partitions, LogDirPartition{Partition: p, Size: partition.Size, OffsetLag: partition.OffsetLag, IsFuture: partition.IsFuture})
				}
				sort.Slice(row.Partitions, func(i, j int) bool { return row.Partitions[i].Partition < row.Partitions[j].Partition })
				info.Size += row.Size
				info.Topics = append(info.Topics, row)
			}
			sort.Slice(info.Topics, func(i, j int) bool { return info.Topics[i].Topic < info.Topics[j].Topic })
			out = append(out, info)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Broker != out[j].Broker {
			return out[i].Broker < out[j].Broker
		}
		return out[i].Dir < out[j].Dir
	})
	return out
}

// MoveLogDir 实现 kafka/brokers/logdirs/move（AlterReplicaLogDirs：同一
// broker 内把分区副本迁到另一 log dir；JBOD 场景）。
func (s *Service) MoveLogDir(ctx context.Context, req AdminRequest) (map[string]any, error) {
	topic := trimSpace(req.Topic)
	dir := trimSpace(req.LogDir)
	target := topic
	if req.BrokerID != nil && req.Partition != nil {
		target = sprintf("%d/%s-%d->%s", *req.BrokerID, topic, *req.Partition, dir)
	}
	if err := ensureWriteAllowed(s.profileOf(req.ConnectionID), "brokers/logdirs/move"); err != nil {
		s.emitAuditSource(req.Source, req.ConnectionID, "brokers-logdirs-move", target, "blocked", err.Error())
		return nil, err
	}
	if topic == "" || dir == "" || req.BrokerID == nil || req.Partition == nil {
		return nil, &InvalidParamsError{Msg: "brokerId, topic, partition and logDir are required"}
	}
	err := s.withAdmin(req.ConnectionID, func(client *kgo.Client) error {
		admin := kadm.NewClient(client)
		cctx, cancel := context.WithTimeout(ctx, adminTimeout)
		defer cancel()
		var alter kadm.AlterReplicaLogDirsReq
		alter.Add(dir, kadm.TopicsSet{topic: {*req.Partition: {}}})
		responses, err := admin.AlterBrokerReplicaLogDirs(cctx, *req.BrokerID, alter)
		if err != nil {
			return err
		}
		var failures []string
		responses.Each(func(resp kadm.AlterReplicaLogDirsResponse) {
			if resp.Err != nil {
				failures = append(failures, resp.Err.Error())
			}
		})
		if len(failures) > 0 {
			return errors.New(strings.Join(failures, "; "))
		}
		return nil
	})
	if err != nil {
		s.emitAuditSource(req.Source, req.ConnectionID, "brokers-logdirs-move", target, "error", err.Error())
		return nil, err
	}
	s.emitAuditSource(req.Source, req.ConnectionID, "brokers-logdirs-move", target, "success", "")
	return map[string]any{"success": true}, nil
}
