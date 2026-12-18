package main

import (
	"encoding/json"
	dbxpluginsdk "github.com/t8y2/dbx/plugins/sdk/go/dbx-plugin-sdk"
	"io.dbx.kafka.plugin/internal/kafkaconn"
)

func (h *pluginHandler) connectCall(method string, params json.RawMessage) (any, *dbxpluginsdk.PluginError) {
	var req kafkaconn.ConnectRequest
	if perr := decodeParams(params, &req); perr != nil {
		return nil, perr
	}
	result, err := h.svc.ConnectCall(getContext(), method, req)
	if err != nil {
		return nil, bizError(err)
	}
	return result, nil
}

func (h *pluginHandler) ksqlCall(method string, params json.RawMessage) (any, *dbxpluginsdk.PluginError) {
	var req kafkaconn.KsqlRequest
	if perr := decodeParams(params, &req); perr != nil {
		return nil, perr
	}
	result, err := h.svc.KsqlCall(getContext(), method, req)
	if err != nil {
		return nil, bizError(err)
	}
	return result, nil
}

func (h *pluginHandler) metricsCall(method string, params json.RawMessage) (any, *dbxpluginsdk.PluginError) {
	var req kafkaconn.MetricsRequest
	if perr := decodeParams(params, &req); perr != nil {
		return nil, perr
	}
	ctx := getContext()
	var (
		result any
		err    error
	)
	switch method {
	case "kafka/metrics/settings":
		result, err = h.svc.MetricsSettings(req)
	case "kafka/metrics/cluster":
		result, err = h.svc.ClusterMetrics(ctx, req)
	case "kafka/metrics/broker":
		result, err = h.svc.BrokerMetrics(ctx, req)
	case "kafka/metrics/export":
		result, err = h.svc.ExportMetrics(ctx, req)
	case "kafka/metrics/push":
		result, err = h.svc.PushMetrics(ctx, req)
	case "kafka/metrics/graphs/list":
		result, err = h.svc.GraphsList(req)
	case "kafka/metrics/graphs/data":
		result, err = h.svc.GraphData(ctx, req)
	default:
		return nil, dbxpluginsdk.MethodNotFound(method)
	}
	if err != nil {
		return nil, bizError(err)
	}
	return result, nil
}
