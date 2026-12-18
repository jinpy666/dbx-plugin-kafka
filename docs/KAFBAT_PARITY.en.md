# Kafbat parity tracker

Reference: Kafbat UI **v1.5.0**, commit `afc9c91` (release tag).
Plugin starting point: Kafka Studio **v0.1.57**,
commit `0fb79d19f087a1409881a8fe63a6946fe27ee3a6`.
Public references: [Kafbat API](https://github.com/kafbat/kafka-ui/blob/v1.5.0/contract/src/main/resources/swagger/kafbat-ui-api.yaml),
[Kafbat release](https://github.com/kafbat/kafka-ui/releases/tag/v1.5.0),
[SerDe initialization](https://github.com/kafbat/kafka-ui/blob/v1.5.0/api/src/main/java/io/kafbat/ui/serdes/SerdesInitializer.java).

This is a staged delivery tracker, not a declaration of full parity. Existing
plugin capabilities are marked unverified until compared with the reference.
Each implementation contribution must add its tests and update this evidence.
The first HEL1 candidate requires only the Connect milestone plus host acceptance;
the other milestones remain in scope for subsequent releases.

| Capability | State | Evidence / next gate |
| --- | --- | --- |
| Multiple Connect clusters, TLS/mTLS, basic/bearer authentication | Implemented | `connect_test.go`; host secret binding/installation acceptance pending |
| Connector/plugin/config discovery, validation, create/update/delete | Implemented | `smoke_connect.py` C2/C3/C7; real worker acceptance must pass |
| Connector and task status, failed task isolation | Implemented | `connect_test.go`; `smoke_connect.py` C5 |
| Pause/resume/stop and restart variants, task restart, offsets reset | Implemented | `connect_test.go`; `smoke_connect.py` C4/C7 |
| All-clusters overview (worker version, connector/task and failure counts), cross-cluster connector list with class, search, sort and CSV export | Implemented | `connect_overview_test.go`; `ConnectPanel.spec.ts`; `smoke_connect.py` C5b |
| Connector/topic/group navigation | Implemented | `ConnectPanel.spec.ts`; browser walkthrough |
| Read-only, destructive confirmation, redaction/audit | Implemented | `connect_test.go`; `ConnectPanel.spec.ts`; `smoke_connect.py` C6 |
| Topic/broker/group/config/ACL inspection and baseline mutations | Existing; reference comparison pending | Existing suites; check reference behaviors before claiming parity |
| Cluster stats, topic clone/recreate, replication-factor change and log-directory listing/move; broker config alter/reset | Implemented | `admin_test.go`; `AdminPanel.spec.ts`; live 3-broker KRaft (apache/kafka 4.3.1) run: RF 1→3 reassignment, replica moved between log dirs, recreate with confirm guard |
| Consumer group lag overview, topic → consumers, offset deletion, active producer view and topic analysis | Implemented | `admin_test.go`; `AdminPanel.spec.ts`; live run: lag 400 → offsets deleted, idempotent producer listed, 500-message analysis completed |
| ACL helper workflows (consumer/producer/streams) and CSV export/sync; client quotas | Implemented | `admin_test.go`; `AdminPanel.spec.ts`; live run with StandardAuthorizer: streams template, CSV dry-run plan/apply, delete gate; quota set/clear |
| Cluster/broker/topic metrics, Prometheus graphs/store/export | Implemented (Prometheus exporters; JMX not supported) | `metrics_config` / `metrics_credentials`; `kafka/metrics/{settings,cluster,broker,export,push,graphs/list,graphs/data}`: kafbat inferred metrics (same names/labels), per-broker exporter scrape with segment stats and 15-minute IO rates, Prometheus text export, on-demand Pushgateway push (job + cluster grouping), kafbat predefined PromQL graphs; Metrics tab. `metrics_test.go`; `MetricsPanel.spec.ts`; live run with apache/kafka 4.3.1 + JMX exporter agent, Pushgateway and Prometheus |
| Message browse/produce/stream/export and existing filters | Existing; reference comparison pending | Existing suites |
| CEL smart filters (kafbat `record` variables, strings/encoders extensions) in consume, export, stream and MCP digest; filter test endpoint; filter error count | Implemented | `cel_filter_test.go`; `CelFilterEditor.spec.ts`; live run on apache/kafka 4.3.1 (consume/export/test, non-JSON value counted as filter error) |
| Forward/backward/tailing seek parity | Existing; reference comparison pending | Message milestone |
| Backend masking across browse/stream/export/MCP (kafbat MASK/REPLACE/REMOVE rules, applied before every filter) | Implemented | `masking_test.go` (kafbat policy cases); live run on apache/kafka 4.3.1: masked key/value in consume, export and stream, text/key/CEL/field filters cannot match masked content, invalid config rejected at connect |
| Schema browse/register/compatibility/delete and current codecs | Existing; reference comparison pending | Existing suites |
| Remaining Schema Registry auth, references and subject strategies | Pending | Schema milestone |
| Built-in key/value SerDes: hex, base64, int32/int64/uint32/uint64, UUID binary, MessagePack, raw Protobuf, embedded Avro, `__consumer_offsets` | Implemented | `serde_test.go` (golden inputs); live run on apache/kafka 4.3.1 incl. `__consumer_offsets` commit and group-metadata records |
| Protobuf file SerDe (local .proto files) and MirrorMaker 2 internal SerDes | Pending | Codec milestone |
| Custom Java SerDe JAR compatibility | Pending | Optional managed JVM; v1.5.0 SerDe API fixtures |
| ksqlDB queries, commands and stream/table browsing | Implemented | `ksqldb_servers` / `ksqldb_credentials` settings; `kafka/ksql/{servers/list,info,execute,streams/list,tables/list}`; kafbat response tables (`/ksql` entities, `/query` streamed rows with header schema split), push queries cut at maxRows/timeout, single statement only, writes gated (DROP/TERMINATE need allow_delete + typed name) and audited without statement text; ksqlDB tab. Verified against confluentinc/ksqldb-server 0.29.0 + apache/kafka 4.3.1 |
| Cloud authentication/managed service gaps | Pending | Compare stable-reference providers; local mocks are insufficient for cloud acceptance |
| Multi-cluster setup, dynamic configuration and file import | Partial via DBX | Compare host connection workflows; no alternate secret store |
| API documentation and MCP surface | Partial via plugin RPC/MCP | Contract docs maintained; compare reference coverage separately |
| Audit history/export/integrations and discovery integrations | Partial; assessment pending | Inspect reference implementation, not README alone |
| UI login providers and per-user resource RBAC | Accepted host gap | DBX core/SDK changes excluded; read-only flags are not RBAC |
| HEL1 signed package/install/restart/persistence/resource/rollback acceptance | Pending | Isolated DBX Web 0.6.69 gate, then operator rollout |

The plugin ID remains `io.dbx.kafka`. Upstream feature PRs do not bump versions or
publish packages. A downstream signed fork release must use a new unique SemVer,
record its actual source SHA and artifact hashes, and pin its update source. Keep
official and fork packages from running simultaneously. Preserve MIT notices and
Apache-2.0 notices for any reused Kafbat components. No Kafbat source is copied in
the first Connect contribution; the REST adapter is implemented in Go.
