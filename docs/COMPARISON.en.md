# Feature and solution comparison

This is a positioning comparison, not a performance, pricing, or security audit.
Third-party capabilities change with versions, platforms, plugins, and commercial
plans; “—” means the capability is not a core built-in experience for that
solution, and “external tooling” means it typically requires a CLI, plugin, or
extra configuration. Third-party entries reflect publicly stated product
positioning; re-check against the target platform and concrete version before
deciding.

## Capability matrix

| Capability | Kafka Studio | kcat / kafkacat | kafka-console-consumer / producer | kafka-ui (Provectus) | AKHQ | Conduktor | Offset Explorer |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Graphical connection management | Built-in | — | — | Built-in | Built-in | Built-in | Built-in |
| Topic/partition/config inspection | Built-in | CLI metadata | — | Built-in | Built-in | Built-in | Built-in |
| Message consumption and search | Workspace + MCP | CLI | CLI | Built-in | Built-in | Built-in/plan-dependent | Built-in |
| Message production | Workspace + MCP (≤64 KiB/message) | CLI | CLI | Built-in | Built-in | Built-in/version-dependent | Built-in/version-dependent |
| Filtering / field-level search | Multi-channel filters + JSON-path projection | DIY pipes/scripts | DIY pipes/scripts | Basic filtering | Basic/version-dependent | Built-in/version-dependent | Basic filtering |
| Streaming consumption (pause/resume/export) | Built-in (JSON/CSV export) | Manual piping | Manual redirection | Version-dependent | Version-dependent | Built-in/version-dependent | Version-dependent |
| Consumer-group lag and offset reset | Built-in + controlled reset | CLI/external scripts | CLI tooling | Built-in | Built-in | Built-in/version-dependent | Built-in |
| ACL management | Built-in (behind confirmation gates) | CLI | kafka-acls CLI | Partial/version-dependent | Built-in/version-dependent | Built-in/version-dependent | Built-in/version-dependent |
| Schema Registry | Confluent + AWS Glue, participates in decoding | No built-in | No built-in | Confluent | Confluent | Built-in/version-dependent | Version-dependent |
| Compression/decoding (gzip/lz4/zstd/snappy, Base64) | Built-in | Partial/scripts | Configuration-dependent | Version-dependent | Version-dependent | Built-in/version-dependent | Version-dependent |
| Read-only / delete-confirmation policy | Built-in (readOnly, allowDelete, two-phase) | Human discipline | Human discipline | Configuration/RBAC | Configuration/RBAC | Built-in/plan-dependent | Human discipline |
| AI/MCP automation tools | Built-in (11 tools, two-phase writes) | — | — | — | — | — | — |
| Data masking | Built-in (connection-level `data_masking`: MASK / REPLACE / REMOVE, applied before every filter) | — | — | Version-dependent | — | Built-in/plan-dependent | — |
| Built-in SerDes / CEL smart filters | Built-in (12 built-in SerDes + kafbat-compatible CEL filters, since 0.1.61) | Version-dependent | Version-dependent | Version-dependent | Version-dependent | Built-in/plan-dependent | — |
| Cluster operations (stats overview, topic clone/recreate, replication-factor change, log dirs, broker configs, quotas) | Built-in (Admin panel, since 0.1.61) | CLI/external scripts | CLI tooling | Version-dependent | Partial/version-dependent | Built-in/plan-dependent | — |
| Kafka Connect / ksqlDB / metrics | Built-in (Connect since 0.1.59; ksqlDB and Prometheus metrics since 0.1.61; JMX metrics not supported) | — | — | Version-dependent | Version-dependent | Built-in/plan-dependent | — |
| Auth matrix (TLS, SASL PLAIN/SCRAM, Kerberos, OAUTHBEARER, MSK IAM) | Built-in | Built-in/configuration | Configuration-dependent | Configuration-dependent | Configuration-dependent | Built-in/version-dependent | Configuration-dependent |
| DBX host secret binding | Native | — | — | — | — | — | — |
| Seven-language plugin UI | Built-in | — | — | Community translations/version-dependent | Version-dependent | Built-in/plan-dependent | — |

## Kafbat UI parity checklist (0.1.61)

Capability-by-capability comparison against kafbat UI **v1.5.0** (kafbat/kafka-ui,
Apache-2.0 — a different project from the "kafka-ui (Provectus)" column above).
States mirror `docs/KAFBAT_PARITY.en.md` — the contributor-maintained tracker is
authoritative for evidence and the next gate:

- **Done**: implemented, with unit / smoke or live-run evidence;
- **Existing, comparison pending**: the plugin already had the capability but it has
  not been checked against the reference item by item, so full parity is not claimed;
- **Partial**: partly implemented, or provided indirectly through the DBX host;
- **Pending**: not implemented, scheduled for a later milestone.

| Capability | State | Notes / evidence |
| --- | --- | --- |
| Multiple Connect clusters, TLS/mTLS, basic/bearer authentication | Done (0.1.59) | `connect_clusters` / `connect_credentials`; host secret-binding installation acceptance pending |
| Connector/plugin/config discovery, validation, create/update/delete | Done (0.1.59) | `kafka/connect/*`; smoke C2 / C3 / C7 |
| Connector and task status, failed-task isolation | Done (0.1.59) | smoke C5 |
| Pause/resume/stop, restart variants, task restart, offsets reset | Done (0.1.59) | offset reset and deletion need allow_delete + name confirmation |
| Connector → topic / consumer-group navigation | Done (0.1.59) | Connect panel and Topics toolbar are cross-linked |
| All-clusters overview (worker version, connector/task and failure counts, connector class, search, sort, CSV export) | Done (0.1.61) | `kafka/connect/overview`; smoke C5b |
| Read-only, destructive confirmation, redaction/audit (Connect) | Done (0.1.59) | smoke C6 |
| Topic/broker/group/config/ACL inspection and baseline mutations | Existing, comparison pending | Existing suites; check reference behaviors before claiming parity |
| Cluster stats, topic clone/recreate, replication-factor change, log-directory listing/move, broker config alter/reset | Done (0.1.61) | `kafka/cluster/stats`, `kafka/topics/{clone,recreate,replication/update}`, `kafka/brokers/{config/alter,logdirs,logdirs/move}` |
| Consumer-group lag overview, topic → consumers, offset deletion, active producers, topic analysis | Done (0.1.61) | `kafka/groups/{lag,offsets/delete}`, `kafka/topics/{groups,producers/list,analysis/*}` |
| ACL helper workflows (consumer/producer/streams) and CSV export/sync; client quotas | Done (0.1.61) | `kafka/acls/{template/create,csv/export,csv/sync}`, `kafka/quotas/*` |
| Cluster/broker/topic metrics, Prometheus graphs / export / Pushgateway | Done (0.1.61) | `metrics_config` / `metrics_credentials`, `kafka/metrics/*`; Prometheus exporters only |
| JMX metrics | **Pending** (not supported) | JMX needs a JVM; only Prometheus exporter scraping is supported |
| Message browse/produce/stream/export and existing filters | Existing, comparison pending | Existing suites |
| CEL smart filters (browse/export/stream/MCP digest) + test endpoint + error count | Done (0.1.61) | `celFilter`, `kafka/messages/filter/test` |
| Forward/backward/tailing seek parity | Existing, comparison pending | Message milestone |
| Backend masking (MASK/REPLACE/REMOVE, applied before every filter) | Done (0.1.61) | `data_masking`; headers are not masked |
| Schema browse/register/compatibility/delete and current codecs | Existing, comparison pending | Existing suites |
| Remaining Schema Registry auth, references and subject strategies | **Pending** | Schema milestone |
| Built-in key/value SerDes (hex / base64 / int / uint / uuid / msgpack / protobuf-raw / avro-embedded / `__consumer_offsets`) | Done (0.1.61) | `keySerde` / `valueSerde` |
| Protobuf file SerDe (local .proto files) and MirrorMaker 2 internal SerDes | **Pending** | Codec milestone |
| Custom Java SerDe JAR compatibility | **Pending** | Requires an optional managed JVM |
| ksqlDB queries, commands and stream/table browsing | Done (0.1.61) | `ksqldb_servers` / `ksqldb_credentials`, `kafka/ksql/*` |
| Cloud authentication / managed-service gaps | **Pending** | Needs acceptance against real managed environments; local mocks are insufficient |
| Multi-cluster setup, dynamic configuration and file import | Partial | Provided through DBX host connection workflows; no alternate secret store |
| API documentation and MCP surface | Partial | Provided through plugin RPC/MCP; coverage needs a separate comparison |
| Audit history / export / integrations and discovery integrations | Partial (assessment pending) | Inspect the reference implementation |
| UI login and per-user resource RBAC | Accepted host gap | Requires DBX core/SDK changes; read-only flags are not RBAC |
| HEL1 signed package install/restart/persistence/resource/rollback acceptance | **Pending** | Isolated DBX Web 0.6.69 gate before operator rollout |

## Positioning notes

- **kcat / kafka-console-consumer / kafka-console-producer**: lightweight, scriptable,
  great for CI and piping. They lack a persistent connection context, filters require
  hand-built pipes, and mistakes have no confirmation gate. Kafka Studio does not replace
  them for glue scripts; it moves everyday inspection and guarded operations into a
  visual workspace with permission boundaries.
- **Kafka web UIs (kafka-ui, AKHQ, etc.)**: independently deployed web services suited
  to shared, read-mostly observation; they require their own deployment, ports, and
  account system. Kafka Studio is a host plugin — connections, credentials (secret
  bindings), and UI follow the DBX workspace with no extra service to run.
- **Commercial desktop tools (Conduktor, Offset Explorer, etc.)**: broad feature sets,
  some gated by commercial plans. Kafka Studio differentiates on “host integration +
  MCP automation + honest safety gates”: AI clients reuse saved connections over MCP,
  and the write path enforces two-phase confirmation with audit logging.
- **Within the DBX plugin family**: the SSH terminal covers hosts and files, Files
  covers filesystems and object storage, LDAP covers directories, and Kafka Studio covers
  Kafka clusters — each reuses DBX host connections, credentials, and the workbench
  bridge instead of reimplementing the others' protocols.

## How to choose

- One-off scripted reads/writes: kcat or kafka-console-* is the lightest option.
- A shared, independently deployed web console for the team: evaluate kafka-ui or AKHQ.
- Commercial governance/monitoring for large data platforms: look at the relevant
  Conduktor edition.
- Already using DBX, or want AI to query and operate Kafka within explicit permission
  boundaries: Kafka Studio keeps connections, credentials, UI, and MCP automation in one
  host-integrated package.
