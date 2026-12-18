package main

// admin_methods.go：Kafbat parity 管理面扩展的方法臂（kafkaconn/admin.go、
// acl_extra.go、analysis.go）。方法名单一事实源见 shared/contracts/methods.json。

import (
	"encoding/json"

	dbxpluginsdk "github.com/t8y2/dbx/plugins/sdk/go/dbx-plugin-sdk"

	"io.dbx.kafka.plugin/internal/kafkaconn"
)

// adminCall 分派 AdminRequest 族方法。
func (h *pluginHandler) adminCall(method string, params json.RawMessage) (any, *dbxpluginsdk.PluginError) {
	var req kafkaconn.AdminRequest
	if perr := decodeParams(params, &req); perr != nil {
		return nil, perr
	}
	ctx := getContext()
	var (
		result any
		err    error
	)
	switch method {
	case "kafka/cluster/stats":
		result, err = h.svc.ClusterStats(ctx, req)
	case "kafka/topics/clone":
		result, err = h.svc.CloneTopic(ctx, req)
	case "kafka/topics/recreate":
		result, err = h.svc.RecreateTopic(ctx, req)
	case "kafka/topics/replication/update":
		result, err = h.svc.UpdateReplicationFactor(ctx, req)
	case "kafka/topics/producers/list":
		result, err = h.svc.ListActiveProducers(ctx, req)
	case "kafka/topics/groups":
		result, err = h.svc.TopicGroups(ctx, req)
	case "kafka/topics/analysis/start":
		result, err = h.svc.StartTopicAnalysis(ctx, req)
	case "kafka/topics/analysis/status":
		result, err = h.svc.TopicAnalysisStatus(ctx, req)
	case "kafka/topics/analysis/cancel":
		result, err = h.svc.CancelTopicAnalysis(ctx, req)
	case "kafka/groups/lag":
		result, err = h.svc.GroupsLag(ctx, req)
	case "kafka/groups/offsets/delete":
		result, err = h.svc.DeleteGroupOffsets(ctx, req)
	case "kafka/brokers/config/alter":
		result, err = h.svc.AlterBrokerConfig(ctx, req)
	case "kafka/brokers/logdirs":
		result, err = h.svc.ListLogDirs(ctx, req)
	case "kafka/brokers/logdirs/move":
		result, err = h.svc.MoveLogDir(ctx, req)
	case "kafka/quotas/list":
		result, err = h.svc.ListQuotas(ctx, req)
	default:
		return nil, dbxpluginsdk.MethodNotFound(method)
	}
	if err != nil {
		return nil, bizError(err)
	}
	return result, nil
}

func (h *pluginHandler) aclTemplateCreate(params json.RawMessage) (any, *dbxpluginsdk.PluginError) {
	var req kafkaconn.ACLTemplateRequest
	if perr := decodeParams(params, &req); perr != nil {
		return nil, perr
	}
	result, err := h.svc.CreateACLTemplate(getContext(), req)
	if err != nil {
		return nil, bizError(err)
	}
	return result, nil
}

func (h *pluginHandler) aclCSV(method string, params json.RawMessage) (any, *dbxpluginsdk.PluginError) {
	var req kafkaconn.ACLCSVRequest
	if perr := decodeParams(params, &req); perr != nil {
		return nil, perr
	}
	var (
		result any
		err    error
	)
	if method == "kafka/acls/csv/export" {
		result, err = h.svc.ExportACLsCSV(getContext(), req)
	} else {
		result, err = h.svc.SyncACLsCSV(getContext(), req)
	}
	if err != nil {
		return nil, bizError(err)
	}
	return result, nil
}

func (h *pluginHandler) quotaUpsert(params json.RawMessage) (any, *dbxpluginsdk.PluginError) {
	var req kafkaconn.QuotaUpsertRequest
	if perr := decodeParams(params, &req); perr != nil {
		return nil, perr
	}
	result, err := h.svc.UpsertQuota(getContext(), req)
	if err != nil {
		return nil, bizError(err)
	}
	return result, nil
}
