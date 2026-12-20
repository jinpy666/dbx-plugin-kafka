package kafkaconn

// acl_extra.go：ACL 辅助工作流（Kafbat parity：consumer/producer/streams
// 模板、CSV 导出与同步）与 client quotas。
//
//	kafka/acls/template/create   按角色模板批量创建 ALLOW ACL
//	kafka/acls/csv/export        全部 ACL 导出为 kafbat 兼容 CSV
//	kafka/acls/csv/sync          CSV 为期望状态：dryRun 出计划，否则增删到一致
//	kafka/quotas/list            client quota 列表
//	kafka/quotas/upsert          设置实体的 quota（未列出的现有 key 被移除）
//
// CSV 列与 kafbat AclCsv 一致：
// Principal,ResourceType,PatternType,ResourceName,Operation,PermissionType,Host
// 枚举取 Kafka Java 名（TOPIC/LITERAL/READ/ALLOW），与 kmsg String() 相同。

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

// ACLCSVHeader kafbat 兼容表头。
const ACLCSVHeader = "Principal,ResourceType,PatternType,ResourceName,Operation,PermissionType,Host"

// ACLTemplateRequest 对应 kafka/acls/template/create。
type ACLTemplateRequest struct {
	ConnectionID string `json:"connectionId"`
	// Kind: consumer | producer | streams
	Kind      string   `json:"kind"`
	Principal string   `json:"principal"`
	Host      string   `json:"host,omitempty"`
	Topics    []string `json:"topics,omitempty"`
	// TopicsPrefix 非空时额外创建 PREFIXED topic ACL。
	TopicsPrefix          string   `json:"topicsPrefix,omitempty"`
	Groups                []string `json:"groups,omitempty"`
	GroupsPrefix          string   `json:"groupsPrefix,omitempty"`
	TransactionalID       string   `json:"transactionalId,omitempty"`
	TransactionalIDPrefix string   `json:"transactionalIdPrefix,omitempty"`
	Idempotent            bool     `json:"idempotent,omitempty"`
	ApplicationID         string   `json:"applicationId,omitempty"`
	InputTopics           []string `json:"inputTopics,omitempty"`
	OutputTopics          []string `json:"outputTopics,omitempty"`
	// DryRun 只返回将创建的 ACL，不提交。
	DryRun bool   `json:"dryRun,omitempty"`
	Source string `json:"source,omitempty"`
}

// ACLCSVRequest 对应 kafka/acls/csv/export 与 kafka/acls/csv/sync。
type ACLCSVRequest struct {
	ConnectionID string `json:"connectionId"`
	Content      string `json:"content,omitempty"`
	DryRun       bool   `json:"dryRun,omitempty"`
	Source       string `json:"source,omitempty"`
}

// ACLSyncResult 对应 kafka/acls/csv/sync。
type ACLSyncResult struct {
	ToAdd    []ACLBinding `json:"toAdd"`
	ToDelete []ACLBinding `json:"toDelete"`
	Applied  bool         `json:"applied"`
	Errors   []string     `json:"errors"`
}

// QuotaEntity client quota 实体（空字段 = 不参与该维度；与 kafbat 同义）。
type QuotaEntity struct {
	User     *string `json:"user,omitempty"`
	ClientID *string `json:"clientId,omitempty"`
	IP       *string `json:"ip,omitempty"`
}

// ClientQuota 对应 kafka/quotas/list 的一行。
type ClientQuota struct {
	QuotaEntity
	Quotas map[string]float64 `json:"quotas"`
}

// QuotaUpsertRequest 对应 kafka/quotas/upsert。
type QuotaUpsertRequest struct {
	ConnectionID string `json:"connectionId"`
	QuotaEntity
	Quotas map[string]float64 `json:"quotas"`
	Source string             `json:"source,omitempty"`
}

// --- 模板 ---

// aclTemplateBindings 纯函数：按 kafbat AclsService 的模板展开 ACL。
//   - consumer：topics READ+DESCRIBE；groups READ+DESCRIBE
//   - producer：topics WRITE+DESCRIBE+CREATE；transactionalId WRITE+DESCRIBE；
//     idempotent → CLUSTER IDEMPOTENT_WRITE
//   - streams：inputTopics READ；outputTopics WRITE；applicationId 前缀的
//     GROUP 与 TOPIC ALL
func aclTemplateBindings(req ACLTemplateRequest) ([]ACLBinding, error) {
	principal := trimSpace(req.Principal)
	if principal == "" {
		return nil, &InvalidParamsError{Msg: "principal is required"}
	}
	if !strings.Contains(principal, ":") {
		return nil, &InvalidParamsError{Msg: "principal must look like User:name"}
	}
	host := firstNonEmpty(trimSpace(req.Host), "*")
	var out []ACLBinding
	add := func(resourceType string, names []string, prefix string, operations ...string) {
		for _, name := range normalizeTopicNames(names) {
			for _, op := range operations {
				out = append(out, ACLBinding{ResourceType: resourceType, ResourceName: name, PatternType: "LITERAL", Principal: principal, Host: host, Operation: op, Permission: "ALLOW"})
			}
		}
		if p := trimSpace(prefix); p != "" {
			for _, op := range operations {
				out = append(out, ACLBinding{ResourceType: resourceType, ResourceName: p, PatternType: "PREFIXED", Principal: principal, Host: host, Operation: op, Permission: "ALLOW"})
			}
		}
	}
	switch strings.ToLower(trimSpace(req.Kind)) {
	case "consumer":
		add("TOPIC", req.Topics, req.TopicsPrefix, "READ", "DESCRIBE")
		add("GROUP", req.Groups, req.GroupsPrefix, "READ", "DESCRIBE")
	case "producer":
		add("TOPIC", req.Topics, req.TopicsPrefix, "WRITE", "DESCRIBE", "CREATE")
		var txn []string
		if id := trimSpace(req.TransactionalID); id != "" {
			txn = []string{id}
		}
		add("TRANSACTIONAL_ID", txn, req.TransactionalIDPrefix, "WRITE", "DESCRIBE")
		if req.Idempotent {
			out = append(out, ACLBinding{ResourceType: "CLUSTER", ResourceName: "kafka-cluster", PatternType: "LITERAL", Principal: principal, Host: host, Operation: "IDEMPOTENT_WRITE", Permission: "ALLOW"})
		}
	case "streams":
		add("TOPIC", req.InputTopics, "", "READ")
		add("TOPIC", req.OutputTopics, "", "WRITE")
		if app := trimSpace(req.ApplicationID); app != "" {
			add("GROUP", nil, app, "ALL")
			add("TOPIC", nil, app, "ALL")
		} else {
			return nil, &InvalidParamsError{Msg: "applicationId is required for streams ACLs"}
		}
	default:
		return nil, &InvalidParamsError{Msg: "kind must be consumer, producer, or streams"}
	}
	if len(out) == 0 {
		return nil, &InvalidParamsError{Msg: "template produced no ACLs: provide topics, groups, prefixes or ids"}
	}
	return out, nil
}

// CreateACLTemplate 实现 kafka/acls/template/create。
func (s *Service) CreateACLTemplate(ctx context.Context, req ACLTemplateRequest) (map[string]any, error) {
	target := strings.ToLower(trimSpace(req.Kind)) + "/" + trimSpace(req.Principal)
	bindings, err := aclTemplateBindings(req)
	if err != nil {
		return nil, err
	}
	if req.DryRun {
		return map[string]any{"acls": bindings, "applied": false, "errors": []string{}}, nil
	}
	if err := ensureWriteAllowed(s.profileOf(req.ConnectionID), "acls/template/create"); err != nil {
		s.emitAuditSource(req.Source, req.ConnectionID, "acls-template-create", target, "blocked", err.Error())
		return nil, err
	}
	var errs, unconfirmed []string
	err = s.withAdmin(req.ConnectionID, func(client *kgo.Client) error {
		admin := kadm.NewClient(client)
		errs = createACLBindings(ctx, admin, bindings)
		if len(errs) == 0 {
			unconfirmed = awaitACLBindings(ctx, admin, bindings)
		}
		return nil
	})
	if err != nil {
		s.emitAuditSource(req.Source, req.ConnectionID, "acls-template-create", target, "error", err.Error())
		return nil, err
	}
	// applied 只在每条绑定都创建成功、且回读可见时为 true：broker 接受
	// CreateACLs 不等于 ACL 生效（未启 authorizer 的集群会静默接受或直接
	// 报 SECURITY_DISABLED），以回读结果为准。
	errs = append(errs, unconfirmed...)
	applied := len(errs) == 0
	state := "success"
	if !applied {
		state = "error"
	}
	s.emitAuditSource(req.Source, req.ConnectionID, "acls-template-create", target, state, sprintf("acls=%d failed=%d", len(bindings), len(errs)))
	return map[string]any{"acls": bindings, "applied": applied, "errors": nonNilStrings(errs)}, nil
}

// 模板落地后的回读校验预算：authorizer 变更在集群内异步传播（ZK 版靠
// watcher），在预算内轮询到全部可见为止。
var (
	aclVerifyWait = 5 * time.Second
	aclVerifyPoll = 200 * time.Millisecond
)

// awaitACLBindings 回读校验：轮询 DescribeACLs 直到 wanted 全部可见，返回
// 仍未确认的绑定及原因（`<CSV 行>: <原因>`，空 = 全部生效）。
func awaitACLBindings(ctx context.Context, admin *kadm.Client, wanted []ACLBinding) []string {
	return pollACLBindings(ctx, wanted, aclVerifyWait, aclVerifyPoll, func(ctx context.Context) ([]ACLBinding, error) {
		return listAllACLs(ctx, admin)
	})
}

// pollACLBindings 回读轮询骨架（读取函数与预算可注入）：直到现状覆盖
// wanted 全部为止；预算用尽或回读终态失败时，返回仍未见到的绑定及原因。
func pollACLBindings(ctx context.Context, wanted []ACLBinding, wait, poll time.Duration, read func(context.Context) ([]ACLBinding, error)) []string {
	deadline := time.Now().Add(wait)
	for {
		existing, err := read(ctx)
		if err == nil {
			missing := missingACLBindings(wanted, existing)
			if len(missing) == 0 {
				return nil
			}
			if !time.Now().Add(poll).Before(deadline) {
				return aclUnconfirmedErrors(missing, "created but not present when read back (the cluster accepted the request but does not enforce ACLs)")
			}
		} else if aclVerifyTerminal(err) || !time.Now().Add(poll).Before(deadline) {
			return aclUnconfirmedErrors(wanted, "not confirmed: "+err.Error())
		}
		select {
		case <-ctx.Done():
			return aclUnconfirmedErrors(wanted, "not confirmed: "+ctx.Err().Error())
		case <-time.After(poll):
		}
	}
}

// aclVerifyTerminal 回读失败是否无需重试：SECURITY_DISABLED 表示集群没开
// authorizer，重试无意义；其余错误（限流、超时、加载中）可能瞬态，交给预算
// 内轮询。
func aclVerifyTerminal(err error) bool {
	var kafkaErr *kerr.Error
	return errors.As(err, &kafkaErr) && kafkaErr.Code == kerr.SecurityDisabled.Code
}

// missingACLBindings 纯函数：wanted 里尚未出现在 existing 的绑定（保持原
// 顺序）。
func missingACLBindings(wanted, existing []ACLBinding) []ACLBinding {
	have := make(map[string]bool, len(existing))
	for _, b := range existing {
		have[aclCSVLine(b)] = true
	}
	var missing []ACLBinding
	for _, b := range wanted {
		if !have[aclCSVLine(b)] {
			missing = append(missing, b)
		}
	}
	return missing
}

func aclUnconfirmedErrors(bindings []ACLBinding, reason string) []string {
	errs := make([]string, 0, len(bindings))
	for _, b := range bindings {
		errs = append(errs, aclCSVLine(b)+": "+reason)
	}
	return errs
}

func createACLBindings(ctx context.Context, admin *kadm.Client, bindings []ACLBinding) []string {
	var errs []string
	for _, binding := range bindings {
		builder, err := aclBuilderFromACL(binding, true)
		if err != nil {
			errs = append(errs, aclCSVLine(binding)+": "+err.Error())
			continue
		}
		cctx, cancel := context.WithTimeout(ctx, adminTimeout)
		results, err := admin.CreateACLs(cctx, builder)
		cancel()
		if err != nil {
			errs = append(errs, aclCSVLine(binding)+": "+err.Error())
			continue
		}
		for _, result := range results {
			if result.Err != nil {
				errs = append(errs, aclCSVLine(binding)+": "+result.Err.Error())
			}
		}
	}
	return errs
}

func nonNilStrings(values []string) []string {
	if values == nil {
		return []string{}
	}
	return values
}

// --- CSV ---

// listAllACLs 全量 ACL（导出/同步专用：普通 list 有过宽拒绝门禁）。
func listAllACLs(ctx context.Context, admin *kadm.Client) ([]ACLBinding, error) {
	builder := kadm.NewACLs().AnyResource().ResourcePatternType(kmsg.ACLResourcePatternTypeAny).
		Operations(kmsg.ACLOperationAny).Allow().AllowHosts().Deny().DenyHosts()
	cctx, cancel := context.WithTimeout(ctx, adminTimeout)
	defer cancel()
	described, err := admin.DescribeACLs(cctx, builder)
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	out := []ACLBinding{}
	for _, result := range described {
		if result.Err != nil {
			return nil, result.Err
		}
		for _, acl := range result.Described {
			binding := aclBindingFromDescribed(acl)
			key := aclCSVLine(binding)
			if seen[key] {
				continue
			}
			seen[key] = true
			out = append(out, binding)
		}
	}
	sortACLBindings(out)
	return out, nil
}

func sortACLBindings(bindings []ACLBinding) {
	sort.Slice(bindings, func(i, j int) bool { return aclCSVLine(bindings[i]) < aclCSVLine(bindings[j]) })
}

// aclCSVLine 规范化 CSV 行（也是同步比较的键）。
func aclCSVLine(b ACLBinding) string {
	return strings.Join([]string{b.Principal, b.ResourceType, b.PatternType, b.ResourceName, b.Operation, b.Permission, b.Host}, ",")
}

// ACLsToCSV 纯函数：ACL → kafbat 兼容 CSV（含表头，\n 换行）。
func ACLsToCSV(bindings []ACLBinding) string {
	lines := make([]string, 0, len(bindings)+1)
	lines = append(lines, ACLCSVHeader)
	for _, b := range bindings {
		lines = append(lines, aclCSVLine(b))
	}
	return strings.Join(lines, "\n") + "\n"
}

// ParseACLCSV 纯函数：解析 kafbat 兼容 CSV（表头可选；空行忽略；枚举大小写
// 不敏感并规范化为 Java 名）。错误带 1 起始的行号。
func ParseACLCSV(content string) ([]ACLBinding, error) {
	content = strings.ReplaceAll(content, "\r\n", "\n")
	lines := strings.Split(content, "\n")
	seen := map[string]bool{}
	out := []ACLBinding{}
	for i, raw := range lines {
		line := strings.TrimSpace(raw)
		if line == "" {
			continue
		}
		if i == 0 && strings.EqualFold(strings.ReplaceAll(line, " ", ""), ACLCSVHeader) {
			continue
		}
		cols := strings.Split(line, ",")
		if len(cols) != 7 {
			return nil, &InvalidParamsError{Msg: sprintf("line %d: expected 7 columns, got %d", i+1, len(cols))}
		}
		for c := range cols {
			cols[c] = strings.TrimSpace(cols[c])
			if cols[c] == "" {
				return nil, &InvalidParamsError{Msg: sprintf("line %d: column %d is blank", i+1, c+1)}
			}
		}
		resourceType, err := aclResourceType(cols[1])
		if err != nil || resourceType == kmsg.ACLResourceTypeAny {
			return nil, &InvalidParamsError{Msg: sprintf("line %d: invalid ResourceType %q", i+1, cols[1])}
		}
		pattern, err := aclPatternType(cols[2])
		if err != nil || (pattern != kmsg.ACLResourcePatternTypeLiteral && pattern != kmsg.ACLResourcePatternTypePrefixed) {
			return nil, &InvalidParamsError{Msg: sprintf("line %d: invalid PatternType %q", i+1, cols[2])}
		}
		operation, err := aclOperationType(cols[4])
		if err != nil || operation == kmsg.ACLOperationAny {
			return nil, &InvalidParamsError{Msg: sprintf("line %d: invalid Operation %q", i+1, cols[4])}
		}
		permission, err := aclPermissionType(cols[5])
		if err != nil || permission == kmsg.ACLPermissionTypeAny {
			return nil, &InvalidParamsError{Msg: sprintf("line %d: invalid PermissionType %q", i+1, cols[5])}
		}
		binding := ACLBinding{
			Principal: cols[0], ResourceType: resourceType.String(), PatternType: pattern.String(), ResourceName: cols[3],
			Operation: operation.String(), Permission: permission.String(), Host: cols[6],
		}
		key := aclCSVLine(binding)
		if seen[key] {
			continue
		}
		seen[key] = true
		out = append(out, binding)
	}
	return out, nil
}

// diffACLs 纯函数：期望 vs 现状 → (toAdd, toDelete)，按 CSV 行排序。
func diffACLs(desired, existing []ACLBinding) (toAdd, toDelete []ACLBinding) {
	want := map[string]ACLBinding{}
	for _, b := range desired {
		want[aclCSVLine(b)] = b
	}
	have := map[string]ACLBinding{}
	for _, b := range existing {
		have[aclCSVLine(b)] = b
	}
	toAdd, toDelete = []ACLBinding{}, []ACLBinding{}
	for key, b := range want {
		if _, ok := have[key]; !ok {
			toAdd = append(toAdd, b)
		}
	}
	for key, b := range have {
		if _, ok := want[key]; !ok {
			toDelete = append(toDelete, b)
		}
	}
	sortACLBindings(toAdd)
	sortACLBindings(toDelete)
	return toAdd, toDelete
}

// ExportACLsCSV 实现 kafka/acls/csv/export。
func (s *Service) ExportACLsCSV(ctx context.Context, req ACLCSVRequest) (map[string]any, error) {
	var bindings []ACLBinding
	err := s.withAdmin(req.ConnectionID, func(client *kgo.Client) error {
		var err error
		bindings, err = listAllACLs(ctx, kadm.NewClient(client))
		return err
	})
	if err != nil {
		return nil, err
	}
	return map[string]any{"content": ACLsToCSV(bindings), "filename": "acls.csv", "count": len(bindings)}, nil
}

// SyncACLsCSV 实现 kafka/acls/csv/sync：CSV 是期望全集——缺的创建、多的删除
// （kafbat syncAclWithAclCsv 同义）。dryRun 只出计划；实际执行时有待删项走
// critical 门禁（allow_delete），只新增走写门禁。
func (s *Service) SyncACLsCSV(ctx context.Context, req ACLCSVRequest) (*ACLSyncResult, error) {
	// 空 content 视为缺参而非"删除全部"：防止漏传字段误清空集群 ACL。
	// 确需清空时传仅含表头的 CSV。
	if strings.TrimSpace(req.Content) == "" {
		return nil, &InvalidParamsError{Msg: "content is required (send a header-only CSV to remove every ACL)"}
	}
	desired, err := ParseACLCSV(req.Content)
	if err != nil {
		return nil, err
	}
	result := &ACLSyncResult{Errors: []string{}}
	err = s.withAdmin(req.ConnectionID, func(client *kgo.Client) error {
		existing, err := listAllACLs(ctx, kadm.NewClient(client))
		if err != nil {
			return err
		}
		result.ToAdd, result.ToDelete = diffACLs(desired, existing)
		return nil
	})
	if err != nil {
		return nil, err
	}
	if req.DryRun || (len(result.ToAdd) == 0 && len(result.ToDelete) == 0) {
		return result, nil
	}
	profile := s.profileOf(req.ConnectionID)
	gate := ensureWriteAllowed(profile, "acls/csv/sync")
	if gate == nil && len(result.ToDelete) > 0 {
		gate = ensureDeleteAllowed(profile, "acls/csv/sync")
	}
	if gate != nil {
		s.emitAuditSource(req.Source, req.ConnectionID, "acls-csv-sync", "cluster", "blocked", gate.Error())
		return nil, gate
	}
	err = s.withAdmin(req.ConnectionID, func(client *kgo.Client) error {
		admin := kadm.NewClient(client)
		result.Errors = append(result.Errors, createACLBindings(ctx, admin, result.ToAdd)...)
		for _, binding := range result.ToDelete {
			builder, err := aclBuilderFromACL(binding, false)
			if err != nil {
				result.Errors = append(result.Errors, aclCSVLine(binding)+": "+err.Error())
				continue
			}
			cctx, cancel := context.WithTimeout(ctx, adminTimeout)
			deleted, err := admin.DeleteACLs(cctx, builder)
			cancel()
			if err != nil {
				result.Errors = append(result.Errors, aclCSVLine(binding)+": "+err.Error())
				continue
			}
			for _, r := range deleted {
				if r.Err != nil {
					result.Errors = append(result.Errors, aclCSVLine(binding)+": "+r.Err.Error())
				}
			}
		}
		return nil
	})
	if err != nil {
		s.emitAuditSource(req.Source, req.ConnectionID, "acls-csv-sync", "cluster", "error", err.Error())
		return nil, err
	}
	result.Applied = true
	state := "success"
	if len(result.Errors) > 0 {
		state = "error"
	}
	s.emitAuditSource(req.Source, req.ConnectionID, "acls-csv-sync", "cluster", state, sprintf("added=%d deleted=%d failed=%d", len(result.ToAdd), len(result.ToDelete), len(result.Errors)))
	return result, nil
}

// --- quotas ---

func quotaEntityComponents(entity QuotaEntity) kadm.ClientQuotaEntity {
	var out kadm.ClientQuotaEntity
	if entity.User != nil {
		out = append(out, kadm.ClientQuotaEntityComponent{Type: "user", Name: entity.User})
	}
	if entity.ClientID != nil {
		out = append(out, kadm.ClientQuotaEntityComponent{Type: "client-id", Name: entity.ClientID})
	}
	if entity.IP != nil {
		out = append(out, kadm.ClientQuotaEntityComponent{Type: "ip", Name: entity.IP})
	}
	return out
}

func quotaEntityFromComponents(components kadm.ClientQuotaEntity) QuotaEntity {
	var out QuotaEntity
	for _, c := range components {
		name := ""
		if c.Name != nil {
			name = *c.Name
		}
		n := name
		switch c.Type {
		case "user":
			out.User = &n
		case "client-id":
			out.ClientID = &n
		case "ip":
			out.IP = &n
		}
	}
	return out
}

func quotaEntityKey(e QuotaEntity) string {
	part := func(p *string) string {
		if p == nil {
			return "-"
		}
		return "=" + *p
	}
	return "user" + part(e.User) + "|client-id" + part(e.ClientID) + "|ip" + part(e.IP)
}

// ListQuotas 实现 kafka/quotas/list（DescribeClientQuotas 全量；Kafka 2.6+）。
func (s *Service) ListQuotas(ctx context.Context, req AdminRequest) (map[string]any, error) {
	rows := []ClientQuota{}
	err := s.withAdmin(req.ConnectionID, func(client *kgo.Client) error {
		admin := kadm.NewClient(client)
		cctx, cancel := context.WithTimeout(ctx, adminTimeout)
		defer cancel()
		described, err := admin.DescribeClientQuotas(cctx, false, nil)
		if err != nil {
			return err
		}
		for _, q := range described {
			row := ClientQuota{QuotaEntity: quotaEntityFromComponents(q.Entity), Quotas: map[string]float64{}}
			for _, v := range q.Values {
				row.Quotas[v.Key] = v.Value
			}
			rows = append(rows, row)
		}
		sort.Slice(rows, func(i, j int) bool { return quotaEntityKey(rows[i].QuotaEntity) < quotaEntityKey(rows[j].QuotaEntity) })
		return nil
	})
	if err != nil {
		return nil, err
	}
	return map[string]any{"quotas": rows}, nil
}

// UpsertQuota 实现 kafka/quotas/upsert（kafbat upsertClientQuotas 同义：
// quotas 为该实体的期望全集——给出的 key 设置，现有但未给出的 key 移除；
// quotas 为空 = 移除该实体全部 quota）。
func (s *Service) UpsertQuota(ctx context.Context, req QuotaUpsertRequest) (map[string]any, error) {
	entity := quotaEntityComponents(req.QuotaEntity)
	target := quotaEntityKey(req.QuotaEntity)
	if err := ensureWriteAllowed(s.profileOf(req.ConnectionID), "quotas/upsert"); err != nil {
		s.emitAuditSource(req.Source, req.ConnectionID, "quotas-upsert", target, "blocked", err.Error())
		return nil, err
	}
	if len(entity) == 0 {
		return nil, &InvalidParamsError{Msg: "at least one of user, clientId or ip is required"}
	}
	for key, value := range req.Quotas {
		if trimSpace(key) == "" || value < 0 {
			return nil, &InvalidParamsError{Msg: sprintf("invalid quota %q=%v", key, value)}
		}
	}
	err := s.withAdmin(req.ConnectionID, func(client *kgo.Client) error {
		admin := kadm.NewClient(client)
		cctx, cancel := context.WithTimeout(ctx, adminTimeout)
		defer cancel()
		var match []kadm.DescribeClientQuotaComponent
		for _, c := range entity {
			match = append(match, kadm.DescribeClientQuotaComponent{Type: c.Type, MatchName: c.Name, MatchType: 0})
		}
		current, err := admin.DescribeClientQuotas(cctx, true, match)
		if err != nil {
			return err
		}
		ops := quotaOps(current, req.Quotas)
		if len(ops) == 0 {
			return nil
		}
		altered, err := admin.AlterClientQuotas(cctx, []kadm.AlterClientQuotaEntry{{Entity: entity, Ops: ops}})
		if err != nil {
			return err
		}
		for _, a := range altered {
			if a.Err != nil {
				return topicErr(a.Err, a.ErrMessage)
			}
		}
		return nil
	})
	if err != nil {
		s.emitAuditSource(req.Source, req.ConnectionID, "quotas-upsert", target, "error", err.Error())
		return nil, err
	}
	s.emitAuditSource(req.Source, req.ConnectionID, "quotas-upsert", target, "success", sprintf("keys=%d", len(req.Quotas)))
	return map[string]any{"success": true}, nil
}

// quotaOps 纯函数：现状 + 期望 → 增量操作（按 key 排序，结果稳定）。
func quotaOps(current kadm.DescribedClientQuotas, desired map[string]float64) []kadm.AlterClientQuotaOp {
	existing := map[string]bool{}
	for _, q := range current {
		for _, v := range q.Values {
			existing[v.Key] = true
		}
	}
	var ops []kadm.AlterClientQuotaOp
	for key, value := range desired {
		ops = append(ops, kadm.AlterClientQuotaOp{Key: key, Value: value})
	}
	for key := range existing {
		if _, keep := desired[key]; !keep {
			ops = append(ops, kadm.AlterClientQuotaOp{Key: key, Remove: true})
		}
	}
	sort.Slice(ops, func(i, j int) bool { return ops[i].Key < ops[j].Key })
	return ops
}
