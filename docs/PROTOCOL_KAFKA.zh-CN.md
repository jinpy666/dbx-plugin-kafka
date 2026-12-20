# Kafka Studio 插件协议文档（PROTOCOL_KAFKA）

> 版本基准：kafka v0.2.0（Phase 1 + Phase 2 商用化）。素材来源与唯一权威：
> `docs/IMPL_PLAN_DBX_KAFKA.zh-CN.md` §0.2/§5（实现必须与本文件同步；
> 按 AGENTS.md 规则 2，**新增/变更方法必须同步本文档**）。
>
> **0.1.61 增量（kafbat/kafka-ui 功能对齐，#103 / #104）**：相对 0.1.60 新增
> 33 个方法（契约 `shared/contracts/methods.json` 67 → 100）与 5 个可选连接
> 字段，下文均以「0.1.61 新增」标注；功能对照与 Pending 路线图见
> `docs/KAFBAT_PARITY.en.md`。Kafka Connect（0.1.59，14 个方法）见 §3.15 与
> 文末「Native Kafka Connect RPC extension」。

## 1. 公共约定

- **传输**：stdio-jsonl —— SDK 帧协议，stdin/stdout 每行一条 JSON-RPC 2.0
  消息（`\n` 结尾），stderr 为诊断通道。
- **方法命名**：`<域>/<动作>`（如 `kafka/topics/list`）。
- **字段命名**：camelCase。
- **connectionId 必填**：除生命周期三方法与事件外，所有领域方法的
  `params.connectionId` 必填；宿主按 workbench 上下文注入。缺失或未知
  连接 → `-32602` / 业务错。
- **错误码**：
  | 码 | 语义 | 例 |
  | --- | --- | --- |
  | `-32602` | 参数错（缺字段/类型不符/取值非法） | `connectionId` 缺失、`partitions` 非法、consume 参数互斥冲突 |
  | `-32000` | 业务错（PluginError） | 连接失败、broker 拒绝、**策略拒绝（blocked）**、未知连接、SR 不可达、ZK 不可达 |
  | `-32601` | 方法未注册/未实现 | 并行开发期，smoke 对其 SKIP 而非 FAIL |
- **响应形状**：成功统一 `{ "ok": true, "data": <payload> }`；失败走
  PluginError（JSON-RPC `error`，`message` + `code`，`data` 附加上下文）。
  下文各方法只描述 `data` 载荷。
- **凭据红线**：`sasl_password`、`tls_client_key`、`sr_password`、
  `glue_secret_access_key`/`glue_session_token`、`msk_secret_access_key`/
  `msk_session_token`/`oauth_static_token` 等 secret binding 字段不落日志、
  不进审计 result、不回显。0.1.59 / 0.1.61 新增的 `connect_credentials`、
  `ksqldb_credentials`、`metrics_credentials`、`properties_import` 同属
  secret binding：只在 `connection/connect|test` 时经 `connection_secrets`
  下发到 sidecar 内存，不持久化、不进日志/审计/响应。
- **connectionId 通用校验**：凡经统一 `decodeParams` 解码的方法（0.1.59 /
  0.1.61 新增的全部领域方法都在内，包括不发起网络请求的
  `kafka/messages/filter/test` 与 `kafka/metrics/settings`）——`connectionId`
  缺失 → `-32602`（`Missing connectionId`）；请求体不是合法 JSON →
  `-32602`。下文各方法不再逐条重复。

## 2. 生命周期方法（SDK/ldap 同款）

| 方法 | 请求 | 返回（data） | 错误语义 |
| --- | --- | --- | --- |
| `connection/test` | `provider{id,databaseType:"kafka"}`、`connection{id,name,external_config,connection_secrets}`、`runtime{host,port,proxy?}` | `{success:true}` | 拨号/认证失败 → `-32000`；连接参数缺失/非法 → `-32602` |
| `connection/connect` | 同上 | `{success:true}` | 同上；成功后按 `connectionId` 缓存 client（指纹失效重建） |
| `connection/disconnect` | `connection{id}` | `{success:true}` | 释放缓存 client 与流式会话 |

配置字段来源：`external_config` 为 manifest config binding 字段
（bootstrap_servers、security_protocol、sasl_*、tls_*、client_id、
read_only、allow_delete，以及 Phase 2 的 connection_source、zk_servers、
kerberos_* 、sr_url、sr_username，Phase 3 的 schema_registry、glue_*、
oauth_token_source、msk_region、msk_access_key_id，0.1.59 的
connect_clusters，0.1.61 的 data_masking、ksqldb_servers、metrics_config），
`connection_secrets`为 secret binding 字段（sasl_password、tls_client_key、
sr_password、glue_secret_access_key、glue_session_token、
msk_secret_access_key、msk_session_token、oauth_static_token，以及
connect_credentials / ksqldb_credentials / metrics_credentials /
properties_import）。

`runtime.host` / `runtime.port` 是 DBX Host transport layers 建立后的最终本地
拨号端点；无结构化代理 route 时，插件必须优先拨该端点，不能自行重建 SSH、
SOCKS5、HTTP CONNECT 或 HTTP tunnel。多 broker Kafka 还可由 Host 在 lifecycle
请求中附加 `runtime.proxy`：

```json
{
  "host": "127.0.0.1",
  "port": 49152,
  "proxy": {
    "type": "socks5",
    "host": "127.0.0.1",
    "port": 1080,
    "username": "optional",
    "password": "secret"
  }
}
```

`proxy` 是可选扩展，`type` 目前仅支持 `socks5` / `socks5h`。存在该字段时，
插件保留 bootstrap 与 Kafka advertised broker 地址，并让 admin、生产、一次性
消费及流式消费共用 SOCKS5 dialer；`proxy.password` 只在生命周期请求内存中
使用，不得写入日志、审计或响应。

**Host 前提（重要）**：本插件按 manifest 约定不绑定 `host`/`port` 字段，
broker 端点来自 `bootstrap_servers`（config binding）。因此只有 Host 做到
以下任一项，transport layers（SSH / SOCKS5 / HTTP CONNECT / HTTP tunnel）
才能真正作用到 Kafka：

1. 由 Host 依据 provider 配置推导隧道终点并把本地转发端口放进
   `runtime.host:port`（单端点场景）；或
2. Host 下发结构化 `runtime.proxy`（多 broker / advertised.listeners 场景，
   这是 Kafka 的标准形态）。

Host API 1.0 的 `plugin_connection_params` 只发送 `runtime.host:port`，且
`connection_remote_endpoint` 对 `db_type=plugin` 取 `connection.host/port`；
插件未绑定该字段时隧道终点为空。此时插件已不再绕开 Host 端点（会拨
`runtime.host:port`），但多 broker 连通性仍取决于 Host 侧补齐上述契约。

## 3. 领域方法

### 3.1 brokers

**`kafka/brokers/list`**

- 请求：无附加字段（`connectionId` 必填）。
- 返回：`brokers[]{nodeId:int, host:string, port:int, rack:string?}`、
  `connectionSource:string`（`bootstrap` = Kafka metadata；`zookeeper` =
  经 ZK `/brokers/ids` 发现，Phase 2）。
- 错误：连接不可用 → `-32000`；`connection_source=zookeeper` 时 ZK 不可达 /
  `/brokers/ids` 为空 → `-32000`（不崩溃）。
- ZK 模式（Phase 2）：`zk_servers` 支持 `host:port[/chroot]`（chroot 由
  zk 客户端自动前缀）；`zk_servers` 未配置 → `-32000`。

**`kafka/brokers/config`**

- 请求：`brokerId:int`（必填）。
- 返回：`entries[]{name, value:string, source, sensitive:bool, isDefault:bool}`；
  `sensitive=true` 的条目 value 以掩码返回。
- 错误：`brokerId` 缺失 → `-32602`；broker 不存在 → `-32000`。

**`kafka/brokers/config/alter`**（0.1.61 新增；写，过 read_only）

- 请求：`name:string`（必填，配置键）、`value?:string|null`（给出 = 设置；
  **缺省或 `null` = 删除该动态配置、回落默认值**）、`brokerId?:int`
  （缺省 = 集群级默认，即所有 broker 共享的 cluster-wide 动态配置）。
- 语义：IncrementalAlterConfigs，单键一次一操作（SET / DELETE）。
- 返回：`{success:true}`。
- 错误：read_only → `-32000`（blocked）；`name` 缺失 → `-32602`；broker
  不存在 / 配置不可动态修改等 broker 拒绝 → `-32000`（透传 broker 错误）。
- 审计：action `kafka/brokers-config-alter`，target `<brokerId>/<name>`
  （集群级为 `cluster-default/<name>`）；**value 不进审计**（broker 配置
  可能含密钥，如 listener 密码），detail 恒空；blocked / error 同样落审计。

**`kafka/brokers/logdirs`**（0.1.61 新增；只读）

- 请求：`brokerIds?:int[]`（缺省/空 = 全部 broker）。
- 语义：DescribeLogDirs——逐 broker 的 log dir 用量。
- 返回：`logDirs[]{broker:int, dir:string, error?:string, size:long,
  totalBytes:long, usableBytes:long, topics[]{topic:string, size:long,
  partitions[]{partition:int, size:long, offsetLag:long, isFuture?:bool}}}`
  （`size` = 该 dir 内全部副本字节合计；`error` 非空 = 该 broker / dir
  描述失败，不影响其他行；行按 broker → dir → topic → partition 升序）。
- 错误：连接不可用 / broker 不存在 → `-32000`。不受 read_only 限制，
  不审计。

**`kafka/brokers/logdirs/move`**（0.1.61 新增；写，过 read_only）

- 请求：`brokerId:int`、`topic:string`、`partition:int`、`logDir:string`
  （四项全必填，任一缺失 → `-32602`）。
- 语义：AlterReplicaLogDirs——把该 broker 上的分区副本迁到**同一 broker
  的另一个 log dir**（JBOD 场景）；数据搬迁由 broker 异步完成。
- 返回：`{success:true}`（请求被 broker 接受）。
- 错误：read_only → `-32000`（blocked）；任一副本级响应报错（目标 dir
  不存在等）→ `-32000`（多个错误以 `; ` 拼接）。
- 审计：action `kafka/brokers-logdirs-move`，target
  `<brokerId>/<topic>-<partition>-><logDir>`。

### 3.2 topics

**`kafka/topics/list`**

- 请求：`includeInternal?:bool`（默认 false，隐藏 `__consumer_offsets` 等内部 topic）。
- 返回：`topics[]{name, topicId:string?, isInternal:bool, partitionCount:int, replicationFactor:int, isHealthy:bool, unhealthyPartitions:int, error?:string}`。
  Phase 3 增量（additive 无开关）：`isHealthy` = 全分区健康（分区判定与
  topics/describe 同款：leader 有效 + ISR 覆盖 replicas + 无 offline）；
  `unhealthyPartitions` = 不健康分区数；topic 元数据加载失败时
  `isHealthy=false` 且 `error` 非空。零额外请求（复用 list 元数据）。
- 错误：连接不可用 → `-32000`。

**`kafka/topics/describe`**

- 请求：`topic:string`（必填）。
- 返回：`partitions[]{partition:int, leader:int, leaderEpoch:int?, replicas:int[], isr:int[], offlineReplicas:int[], isHealthy:bool}`
  （isHealthy = ISR 覆盖 replicas 且无 offline）。
- 错误：`topic` 缺失 → `-32602`；topic 不存在 → `-32000`。

**`kafka/topics/create`**

- 请求：`topics:string[]`（≥1）、`partitions:int`（≥1）、
  `replicationFactor:int`（≥1，受集群 broker 数上限）、
  `config?:map<string,string>`（逐 topic 应用）。
- 返回：`results[]{topic:string, ok:bool, error?:string}`（逐条成败）。
- 错误：read_only → `-32000`（blocked）；参数非法 → `-32602`；审计记一条。

**`kafka/topics/delete`**（critical 门禁）

- 请求：`topics:string[]`、`confirmTopic:string`（必填，与被删 topic 同名的
  确认字段，防误删；任一条不匹配 → `-32602`，审计记 `denied`）。
- 返回：`results[]{topic, ok, error?}`。
- 错误：read_only 或 `allow_delete=false` → `-32000`（blocked）；审计。
- 语义备注（**0.1.61-beta.2**）：删除成功后，该连接上绑定被删 topic 的
  消费 client 与元数据缓存一并作废——同名 topic 之后重建（插件内或外部）
  再生产，`messages/consume` 读到的是新 topic 的消息。

**`kafka/topics/records/clear`**（critical 门禁，Phase 3）

- 请求：`topic:string`（必填）、`confirmTopic:string`（必填，与 topic 同名，
  复用 topics/delete 单 topic 确认语义；不匹配 → `-32602`）。
- 语义：把各分区已可见记录清空——取每分区 high watermark 后
  `DeleteRecords(offset=hw)`（KIP-107，**最低 broker 版本 0.11**；旧 broker
  分区行内业务错透传）。清空后 latest==earliest；不影响删除后新写入。
- 返回：`rows[]{partition:int, deleted:long|null, lowWatermark:long|null,
  ok:bool, error?:string}`；`deleted` = 删除前 hw − 删除后 lowWatermark
  （任一段 offset 取不到 → 该行 `deleted`/`lowWatermark` 置 `null`，不影响
  其他分区；行按 partition 升序）。
- 错误：read_only 或 `allow_delete=false` → `-32000`（blocked）；
  `confirmTopic` 不匹配 → `-32602`；审计 action `topics.records.clear`，
  detail `partitions=N`。

**`kafka/topics/partitions/update`**

- 请求：`partitions:map<topic,int>`（新分区数，**只增**——小于当前值 → `-32602`）。
- 返回：`results[]{topic, ok, error?}`。
- 错误：read_only → `-32000`（blocked）；审计。

**`kafka/topics/config/get`**

- 请求：`topic:string`。
- 返回：`entries[]`（同 brokers/config 形状）。

**`kafka/topics/config/alter`**

- 请求：`topic:string`、`config:map<string,string>`（set）、
  `deleteKeys?:string[]`（还原默认）。
- 返回：`entries[]`（alter 后的当前配置）。
- 错误：read_only → `-32000`（blocked）；审计。

**`kafka/topics/offsets/list`**

- 请求：`topics:string[]`、`offsetTime?:string`
  （`earliest`(-2) | `latest`(-1) | `max-timestamp`(-3) | `log-start`(-4) |
  RFC3339 | unix 毫秒；默认 `latest`。Phase 2 全策略；负数整数是协议保留值
  会被拒绝）。
- 返回：`rows[]{topic, partition:int, offset:int, timestamp:int?, leaderEpoch:int?, error?:string}`
  （单分区失败在行上标 `error`，不整体失败）。
- 错误：时间解析失败 → `-32602`。

**`kafka/topics/clone`**（0.1.61 新增；写，过 read_only）

- 请求：`topic:string`（源 topic）、`newTopic:string`（新 topic，须与源
  不同）、`partitions?:int`、`replicationFactor?:int`（可选覆盖，>0 才生效；
  缺省沿用源 topic 的分区数 / 副本因子）。
- 语义：按源 topic 的分区数、副本因子与 **topic 级动态配置**（非默认项）
  新建 topic——**只复制规格，不复制消息**。源 topic 不存在 → `-32000`。
- 返回：`{topic:string, partitions:int, replicationFactor:int,
  config:map<string,string>}`（新 topic 的实际规格）。
- 错误：read_only → `-32000`（blocked，先于参数校验）；`topic` /
  `newTopic` 缺失或同名 → `-32602`；新 topic 已存在等 broker 拒绝 →
  `-32000`。
- 审计：action `kafka/topics-clone`，target `<源topic>-><新topic>`。

**`kafka/topics/recreate`**（0.1.61 新增；critical 门禁 = read_only +
allow_delete + confirmTopic）

- 请求：`topic:string`、`confirmTopic:string`（须与 topic 同名）。
- 语义：清空 topic 的另一种方式——读出原分区数 / 副本因子 / 动态配置后
  删除，再按原规格重建。broker 删除是异步的，重建按 1s 间隔重试至多 30s
  （期间报 TOPIC_ALREADY_EXISTS）；整个请求最长约 60s（20s admin 预算 +
  30s 等待 + 10s 就绪确认），调用方需相应放宽 invoke 超时。**已删除但重建
  失败**时返回 `-32000`，消息以 `topic "X" was deleted but could not be
  recreated:`（或 `… but recreation timed out`）开头——数据已丢，调用方必须
  据此告警。**0.1.61-beta.2 起**：`CreateTopics` 成功后继续确认新 topic
  已完全可用（每 100 ms 一轮、至多 10 s：元数据列出全部分区且各有 leader、
  每个分区都能答出 end offset）才返回，并刷新该连接的元数据缓存、作废
  绑定旧 topic 的消费 client——返回后同一连接上的 `topics/describe`、
  `topics/offsets/list`、`messages/consume`（含重建后生产的消息）立即可用，
  不再有约 5 s 的过渡期。确认超时返回 `-32000`，消息以 `topic "X" was
  recreated but is not fully available yet:` 开头（topic 已重建，数据已丢）。
- 返回：`{topic, partitions:int, replicationFactor:int,
  config:map<string,string>}`（重建后的规格）。
- 错误：read_only 或 `allow_delete=false` → `-32000`（blocked）；
  `topic` 缺失 → `-32602`；`confirmTopic` 缺失 / 不匹配 → `-32602`
  （审计记 `denied`）。
- 审计：action `kafka/topics-recreate`，target `<topic>`，成功 detail
  `partitions=N rf=N`。

**`kafka/topics/replication/update`**（0.1.61 新增；写，过 read_only）

- 请求：`topic:string`、`replicationFactor:int`（≥1）。
- 语义：把 topic 各分区副本数调到目标值——增副本挑负载最低且未持有该分区
  的在线 broker，减副本保留 preferred leader、从负载最高的副本移除，离线
  broker 先剔除；负载口径为全集群副本分布。提交
  AlterPartitionAssignments（**最低 broker 版本 2.4**），数据搬迁由 broker
  异步完成，方法只返回提交的目标副本列表。
- 返回：`{topic:string, replicationFactor:int, assignments[]{partition:int,
  replicas:int[], error?:string}}`（按 partition 升序；单分区提交失败在行
  上标 `error`，不整体失败）。
- 错误：read_only → `-32000`（blocked，先于参数校验）；`topic` 缺失 /
  `replicationFactor` <1 / 超过在线 broker 数 / 与当前值相同 → `-32602`；
  topic 不存在 → `-32000`。
- 审计：action `kafka/topics-replication-update`，target `<topic>`，
  detail `rf=N`。

**`kafka/topics/producers/list`**（0.1.61 新增；只读）

- 请求：`topic:string`（必填）。
- 语义：DescribeProducers（KIP-664，**最低 broker 版本 2.8**）——分区上
  活跃（幂等 / 事务）producer 的状态。
- 返回：`{producers[]{partition:int, leader:int, producerId:long,
  producerEpoch:int, lastSequence:int, lastTimestamp:long,
  coordinatorEpoch:int, currentTxnStartOffset:long},
  errors[]{partition:int, error:string}}`（分区级错误逐行返回，不让单分区
  失败吞掉整体结果）。
- 错误：`topic` 缺失 → `-32602`；topic 不存在 / 连接不可用 → `-32000`。
  不受 read_only 限制，不审计。

**`kafka/topics/groups`**（0.1.61 新增；只读）

- 请求：`topic:string`（必填）。
- 语义：列出消费该 topic 的消费组及 lag（kafbat getTopicConsumerGroups
  同义）。
- 返回：`groups[]{group:string, state?:string, coordinator:int, members:int,
  topics:string[], lag:long, error?:string}`——只含消费该 topic 的组，
  `topics` / `lag` 只统计该 topic（`lag` = 各分区正 lag 之和）；组描述
  失败在行上标 `error`。无匹配组 → 空数组。
- 错误：`topic` 缺失 → `-32602`；连接不可用 → `-32000`。不受 read_only
  限制，不审计。

**`kafka/topics/analysis/start`、`kafka/topics/analysis/status`、
`kafka/topics/analysis/cancel`**（0.1.61 新增；只读后台任务，不过门禁、
不审计）

- 请求：三者均只要 `topic:string`（必填，缺失 → `-32602`）。
- **start**：对 topic 做一次全量扫描统计，立即返回当前快照（通常为
  `state:"running"`；空 topic 可能直接 `completed`），调用方以 status 轮询。扫描范围是启动时刻的 `[start, end)` offset 快照；统计口径同
  kafbat：消息数、offset / 时间戳范围、空 key/value 数、key/value 字节大小
  分布（sum / min / max / avg / p50 / p75 / p95 / p99 / p999）、近似去重数
  （HyperLogLog p=14，误差约 1%）与近 14 天每小时消息数；分位数基于 4096
  容量蓄水池抽样。**消息内容只在 sidecar 内存中哈希，不落盘、不回传**。
  同一连接同一 topic 同时只跑一个任务：已有任务 `running` 时 start 直接
  返回其当前快照（幂等）；已结束的任务再次 start 会重新扫描。连续 5s 无
  新记录即视为扫完（事务控制记录 / 压缩空洞场景）。
- **status**：返回进度与完成后的统计；无任务 → `state:"none"`。
- **cancel**：取消在途任务并返回状态（取消异步生效，返回值可能短暂仍为
  `running`）；无任务等同 status。连接断开 / sidecar 退出时该连接的全部
  任务自动取消。
- 返回：`{topic:string, state:"none"|"running"|"completed"|"canceled"|"failed",
  scanned:long, total:long, percent:float, startedAt?:long, finishedAt?:long,
  error?:string, result?:{total:AnalysisStats, partitions:AnalysisStats[]}}`
  （时间戳为 unix 毫秒；`total` = 扫描快照的消息总数，`percent` 一位小数）；
  `AnalysisStats{partition?:int（仅 partitions[] 有）, totalMessages:long,
  minOffset?:long, maxOffset?:long, minTimestamp?:long, maxTimestamp?:long,
  nullKeys:long, nullValues:long, approxUniqKeys:long, approxUniqValues:long,
  keySize:AnalysisSizeStats, valueSize:AnalysisSizeStats,
  hourlyCounts?:[]{hourStart:long, count:long}（仅 total 有）}`；
  `AnalysisSizeStats{sum, min, max, avg, p50, p75, p95, p99, p999:long,
  samples:long}`。
- 错误：`topic` 缺失 → `-32602`；topic 不存在 / 连接不可用 / 起止 offset
  取不到 → `-32000`。扫描阶段的失败不报 RPC 错误，置
  `state:"failed"` + `error`。
- **已知限制**：在途任务数无并发上限（评审 P2，排入后续版本）。

### 3.3 groups

**`kafka/groups/list`**

- 请求：无附加字段。
- 返回：`groups[]{group:string, state:string, protocolType:string, coordinator:int?}`。

**`kafka/groups/describe`**

- 请求：`group:string`。
- 返回：`members[]{memberId, instanceId?, clientId, clientHost, assignments:map<topic,int[]>}`。
- 错误：组不存在 → `-32000`。

**`kafka/groups/offsets/list`**

- 请求：`group:string`、`topics?:string[]`（空/缺省 = committed 全量）。
- 返回：`rows[]{topic, partition:int, startOffset:int, endOffset:int, committedOffset:int, lag:int}`、
  `totalLag:int`、`hasCommitted:bool`。
  **Option 语义**：组从未提交（`__consumer_offsets` 无记录）→
  `hasCommitted:false` 且 `rows` 为空，与"已提交且零 lag"明确区分。
- 错误：组不存在 → `-32000`。

**`kafka/groups/delete`**（critical 门禁）

- 请求：`group:string`、`confirmGroup:string`（确认字段，与 group 同名才放行；
  缺失/不匹配 → `-32602`——与 topics/delete 的 confirmTopic 同级）。
- 返回：空 `data`。
- 错误：read_only 或 `allow_delete=false` → `-32000`（blocked）；
  `confirmGroup` 缺失/不匹配 → `-32602`；审计。

**`kafka/groups/offsets/reset`**

- 请求：`group:string`、`topics:string[]`、
  `resetTo:"earliest"|"latest"|"timestamp"|"partitionOffset"`、
  `timestampMs?:int`（resetTo=timestamp 必填）、
  `partitionOffsets?:map<topic,map<partition,int>>`（resetTo=partitionOffset 必填；
  嵌套 topic 维度以支持多 topic 组；单 topic 场景可只写一个键）。
- 返回：`rows[]{topic, partition:int, ok:bool, error?}`。
- 错误：read_only → `-32000`（blocked）；组合参数缺失/冲突 → `-32602`；
  审计。组不存在时 reset 会经 CommitOffsets 建出该组——「对新组名 reset
  播种 committed offsets」是受支持用法，创建事实记入审计明细
  （`group created by reset`）。

**`kafka/groups/lag`**（0.1.61 新增；只读）

- 请求：无附加字段。
- 语义：全部消费组的 lag 概要（ListGroups + Lag）。
- 返回：`groups[]`（行形状同 §3.2 `kafka/topics/groups`；`topics` / `lag`
  为该组全部已提交 topic 的汇总）；无消费组 → 空数组。
- 错误：连接不可用 → `-32000`。不受 read_only 限制，不审计。

**`kafka/groups/offsets/delete`**（0.1.61 新增；critical 门禁 = read_only +
allow_delete + confirmGroup）

- 请求：`group:string`、`topic:string`（均必填）、`confirmGroup:string`
  （须与 group 同名）。
- 语义：删除该组在 topic **全部分区**上的已提交 offset（OffsetDelete，
  **最低 broker 版本 2.4**）。组仍有活跃成员订阅该 topic 时 broker 拒绝，
  错误落在分区行上。只删 offset，不动消息数据。
- 返回：`rows[]{partition:int, ok:bool, error?:string}`（按 partition
  升序）。
- 错误：read_only 或 `allow_delete=false` → `-32000`（blocked，先于参数
  校验）；参数缺失 → `-32602`；`confirmGroup` 缺失 / 不匹配 → `-32602`
  （审计记 blocked）；topic 不存在 → `-32000`。
- 审计：action `kafka/groups-offsets-delete`，target `<group>/<topic>`，
  detail `partitions=N`。

### 3.4 acls

**`kafka/acls/list`**

- 请求：`filter{}`（`resourceType?:topic|group|cluster|transactionalId|delegationToken|user`、
  `resourceName?`、`patternType?`、`principal?`、`host?`、`operation?`、
  `permissionType?`）。**过宽过滤拒绝**：filter 为空对象 → `-32602`
  （防全量枚举打爆 controller）。
- 返回：`acls[]{resourceType, resourceName, patternType, principal, host, operation, permission}`。

**`kafka/acls/create`**

- 请求：`acl{resourceType, resourceName, patternType, principal, host, operation, permission}`（全必填）。
- 返回：空 `data`。
- 错误：read_only → `-32000`（blocked）；字段非法 → `-32602`；审计。

**`kafka/acls/delete`**（critical 门禁）

- 请求：`filter{}`（同 list 的形状，同样拒绝过宽）。
- 返回：`matched[]{...同 acl 条目}`（删除前匹配到的条目）。
- 错误：read_only 或 `allow_delete=false` → `-32000`（blocked）；审计。

**`kafka/acls/template/create`**（0.1.61 新增；dryRun 免门禁，实写过 read_only）

- 请求：`kind:string`（`consumer` | `producer` | `streams`，大小写不敏感）、
  `principal:string`（必填，须形如 `User:name`）、`host?:string`（缺省
  `*`）、`dryRun?:bool`（`true` = 只返回将创建的 ACL，不提交、不过门禁、
  不审计）。模板字段（均可选；展开为空 → `-32602`）：

  | kind | 字段 | 生成的 ALLOW ACL |
  | --- | --- | --- |
  | `consumer` | `topics?:string[]` / `topicsPrefix?:string`；`groups?:string[]` / `groupsPrefix?:string` | topic 与 group 的 `READ` + `DESCRIBE`（列表项为 LITERAL，前缀为 PREFIXED） |
  | `producer` | `topics?` / `topicsPrefix?`；`transactionalId?:string` / `transactionalIdPrefix?:string`；`idempotent?:bool` | topic 的 `WRITE` + `DESCRIBE` + `CREATE`；transactionalId 的 `WRITE` + `DESCRIBE`；`idempotent=true` 另加 CLUSTER `kafka-cluster` 的 `IDEMPOTENT_WRITE` |
  | `streams` | `applicationId:string`（**必填**，缺失 → `-32602`）；`inputTopics?:string[]`；`outputTopics?:string[]` | 输入 topic `READ`、输出 topic `WRITE`，以及 `applicationId` 前缀的 GROUP 与 TOPIC `ALL`（PREFIXED） |

- 返回：`{acls:ACLBinding[], applied:bool, errors:string[]}`——`acls` 为
  模板展开的全部条目（形状同 acls/list，`permission` 恒 `ALLOW`）。
  **`applied`（0.1.61-beta.2 起以回读为准）**：`true` 当且仅当每条绑定都
  创建成功、且随后 `DescribeACLs` 回读确认全部已存在（至多轮询 5 s）；
  否则 `false`，`errors[]` 每项为 `<CSV 行>: <原因>`（创建被拒、`not
  confirmed: <回读错误>`、或 `created but not present when read back`）。
  dryRun 恒 `applied:false`。RPC 本身仍是成功响应，逐条失败不整体失败；
  未启 authorizer 的集群上此前恒返回 `applied:true`，现在如实为 `false`。
- 错误：`principal` 缺失 / 格式不对、`kind` 非法、streams 缺
  `applicationId`、模板展开为空 → `-32602`（dryRun 之前即校验）；实写时
  read_only → `-32000`（blocked）。
- 审计：action `kafka/acls-template-create`，target `<kind>/<principal>`，
  detail `acls=N failed=M`（dryRun 不审计）；`M>0`（含回读未确认）记
  `error`，全部生效才记 `ok`。

**`kafka/acls/csv/export`**（0.1.61 新增；只读）

- 请求：无附加字段。
- 语义：导出**全部** ACL（DescribeACLs any-filter，不受 acls/list 的过宽
  拒绝门禁约束）为 kafbat 兼容 CSV。
- 返回：`{content:string, filename:"acls.csv", count:int}`。表头固定
  `Principal,ResourceType,PatternType,ResourceName,Operation,PermissionType,Host`，
  枚举用 Kafka Java 名（`TOPIC` / `LITERAL` / `READ` / `ALLOW`），按行字典
  序，`\n` 换行。
- 错误：连接不可用 / broker 拒绝 → `-32000`。不受 read_only 限制，
  不审计。
- **已知限制**：`content` 未做电子表格公式注入中和（以 `=` / `+` / `-` /
  `@` 开头的 principal / 资源名），用表格软件打开前请自行核查（评审 P2）。

**`kafka/acls/csv/sync`**（0.1.61 新增；dryRun 出计划免门禁；执行 = 写门禁
+（有删除项时）allow_delete）

- 请求：`content:string`（必填，kafbat 兼容 CSV：表头可选、空行忽略、枚举
  大小写不敏感）、`dryRun?:bool`。
- 语义：**CSV 是期望全集**——现状缺的创建、CSV 里没有的删除（kafbat
  syncAclWithAclCsv 同义）。空 / 纯空白 `content` 视为缺参而非「删除全部」
  （防漏传字段误清空集群 ACL）；确需清空请传仅含表头的 CSV。
- 流程：解析 → 拉取全部 ACL → diff 出 `toAdd` / `toDelete` →
  `dryRun=true` 或 diff 为空时直接返回计划（`applied:false`，不过门禁、
  不审计）；否则先过 read_only 写门禁，**`toDelete` 非空时再过
  `allow_delete`**，通过后逐条 CreateACLs / DeleteACLs。
- 返回：`{toAdd:ACLBinding[], toDelete:ACLBinding[], applied:bool,
  errors:string[]}`（逐条失败不整体失败，`errors[]` 每项为
  `<CSV 行>: <错误>`）。
- 错误：`content` 缺失、列数不是 7、存在空列、枚举非法 → `-32602`（消息
  带 1 起始行号）；门禁拒绝 → `-32000`（blocked）；连接不可用 → `-32000`。
- 审计：action `kafka/acls-csv-sync`，target `cluster`，detail
  `added=N deleted=M failed=K`（dryRun / 无变更不审计）。

### 3.5 messages

**`kafka/messages/produce`**

- 请求：`topic:string`、`key?:string`、`value:string`（必填，与
  `valueBase64` **二选一**，同给 → `-32602`；纯空白文本视同未填 →
  `value (or valueBase64) is required`，空白/空载荷请走 `valueBase64`
  通道）、`keyBase64?:string`
  （二进制 key 保真，与 `key` 二选一）、`headers?:map<string,string>`、
  `partition?:int`、`count?:int`（批量条数，≤1000，默认 1）、
  `compression?:"gzip"|"lz4"|"zstd"|"snappy"`、
  `acks?:"all"|"1"`（投递确认级别，缺省 `all`；`1` = 仅 leader 确认。
  **`0` 不支持**：生产为同步 ProduceSync 语义，客户端 promise 依赖 broker
  响应，acks=0 会拖到请求超时才失败 → 传 `0`/`none` 返回 `-32602`）、
  `enableIdempotence?:bool`（幂等生产 / Kafka 服务端去重，缺省 `true` =
  客户端默认幂等开；`false` 显式关闭。`acks=1` 必须配合
  `enableIdempotence=false`，否则 `-32602`）、
  `schema?:{subject, version?:int, format?:"avro"|"json"|"protobuf"}`（Phase 2
  avro/json；Phase 3 增 protobuf）。
- **schema 挂载语义**（Phase 2）：提供 `schema` 时 `value`/`valueBase64`
  是**未编码载荷**（Avro = JSON 文本；JSON = JSON 文本；PROTOBUF = JSON
  文本，protojson 语义），sidecar 按 SR 元数据（subject + version，缺省
  latest）把载荷编码为 Avro 二进制 / 校验后的 JSON / protobuf 二进制
  （protojson → 动态消息），并打包 Confluent wire format
  （magic byte 0 + 4 字节大端 schemaID + 载荷）后生产。SR 未配置（sr_url
  空）或元数据不存在 → `-32000`。
  **PROTOBUF wire framing**：schemaID 与 protobuf 载荷之间还有 Confluent
  message index 数组段——目标 message 的声明序号路径（顶层序号 → 逐级嵌套
  序号）各以一个 varint 紧密拼接，无长度前缀（单顶层 message = 单字节
  `0x00`）；message 消歧沿用 subject 约定（剥 `-key`/`-value` 后缀取尾段
  PascalCase 唯一命中，否则报错列出候选）。AVRO/JSON 无此段；消费侧对
  早期版本漏写该段的历史记录自动回退按原始载荷解码。
- 返回：`{partition:int, offset:int, timestamp:int}`（首条消息定位；
  count>1 时为末条 offset）。
- 错误：read_only → `-32000`（blocked）；count 超限 / acks 取值非法 /
  acks=1 与幂等冲突 → `-32602`；
  topic 不存在且未自动创建 → `-32000`；审计。

**`kafka/messages/consume`**

- 请求：`ConsumeParams`（见 §4，`topic` 必填；Phase 2 新增 `schema?`；工作台
  停止按钮另带 `consumeId?`——本次消费的取消句柄）。
- **schema 解码语义**（Phase 2）：提供 `schema` 时按 Confluent wire format
  解包（魔数字节 0 + schemaID），解析 SR 元数据（指定 `subject` 时按
  subject+version 取，否则按 schemaID 反查 `/schemas/ids/<id>`），把载荷
  解码为 JSON 文本（Avro 二进制 → JSON；JSON 透传校验；PROTOBUF →
  剥 message index 段 → 动态消息 → protojson 渲染，Phase 3；对早期版本
  漏写 index 段的历史记录自动回退按原始载荷解码）。命中消息附加
  `schemaId`、`schemaSubject`、`schemaVersion` 字段；解码失败**不中断
  消费**，置 `decodeError`。元数据按 schemaID / subject+version 在本次
  消费（或流式会话）内缓存，同 ID 只请求一次 SR。
- 返回：`{messages:MessageView[], scanned:int, matched:int, limited:bool, hasMore:bool, timedOut?:bool, cancelled?:bool, retentionTruncated?:bool, nextPartitionOffsets:map<partition,int>}`
  （`nextPartitionOffsets` 可作续读游标；`timedOut`=扫描窗口（timeoutMs）到点
  退出——hasMore 为真可能只是超时而非「还有更多」，调用方应据此提示而非静默空结果；
  `cancelled`=被 `consume/cancel` 提前中断——messages 为停止前的部分结果，
  scanned/matched 计数完整，徽标语义同 timedOut 优先展示；
  `retentionTruncated`=命中留存达到服务端字节预算（256MiB 兜底）——messages 为
  预算内子集、matched 计数完整，调用方应提示缩小范围或分批拉取）。
- **0.1.61 增量字段**：`filterErrors?:int`（`celFilter` 求值失败的记录数，
  这些记录按不匹配处理、不中断消费）、`masked?:bool`（连接配置的
  `data_masking` 规则命中本 topic，返回的 key / value 已脱敏）。参数
  `keySerde` / `valueSerde` / `celFilter` 与处理顺序见 §4。
- 错误：参数互斥冲突（见 §4）→ `-32602`；连接不可用 → `-32000`。

**`kafka/messages/consume/cancel`**

- 请求：`connectionId:string`、`consumeId:string`（缺失 → `-32602`）。
- 返回：`{success:bool}`——`true`=已中断在途消费；`false`=未知/已结束的
  consumeId（幂等，调用方可按「已停止」处理）。
- 语义：一次性消费是同步 RPC，宿主 invoke 无请求中断信号——调用方为每次
  消费生成 uuid 作为取消句柄随 `ConsumeParams.consumeId` 携带；sidecar 在
  启动期（Ping）之前把取消根 ctx 登记进注册表，本方法按句柄触发——启动
  阶段被取消返回 `cancelled:true` 的空结果，扫描阶段被取消则消费循环立即
  退出并经原请求返回 `cancelled:true` 的部分结果（commit 语义不变：取消退
  出仍走既有 commit 路径）。请求结束即注销句柄；同句柄复用时后登者覆盖。

**`kafka/messages/export`**

- 请求：`ConsumeParams` + `format:"json"|"csv"`、`limit?:int`（≤10000，默认 1000）。
- 返回：`{content:string, filename:string, contentType:string, scanned:int, matched:int, exported:int, hasMore:bool, retentionTruncated?:bool}`；
  filename 形如 `dbx-kafka-<topic>-<yyyyMMdd-HHmmss>.json|.csv`。
  宿主 1.0 无 save-file 能力，前端以 Blob URL 下载。`retentionTruncated` 语义同
  consume：导出内容为预算内子集，计数完整。0.1.61 增量字段 `filterErrors?`、
  `masked?` 语义同 consume。
- 错误：format 非法 / limit 超限 → `-32602`。

**`kafka/messages/filter/test`**（0.1.61 新增；离线求值，不过门禁、不审计）

- 请求：`filterCode:string`（CEL 脚本，必填）、`key?:string`、
  `value?:string`、`headers?:map<string,string>`、`partition?:int`、
  `offset?:long`、`timestampMs?:long`（手写样例记录，字段含义同 `celFilter`
  的 `record`，见 §4）。`connectionId` 仍须非空（通用 `decodeParams`
  校验），但**不要求连接处于 active 状态**、不发起任何网络请求。
- 语义：对样例求值 CEL 智能过滤器（kafbat executeSmartFilterTest 同义），
  供编辑器内联提示。
- 返回：`{result:bool, error?:string}`——**编译错 / 求值错不作为 RPC
  错误**，放在 `error` 里（`result=false`）；`filterCode` 缺失同样走
  `error`（`filterCode is required`）。

### 3.6 stream（流式消费会话）

**`kafka/stream/start`**

- 请求：`ConsumeParams`（同一次性消费；0.1.61 起 `keySerde` / `valueSerde` /
  `celFilter` 与连接级 `data_masking` 脱敏同样对流式会话生效，语义见 §4）。
- 返回：`{sessionId:string}`。
- 会话上限 20，超出 → `-32000`；参数互斥冲突 → `-32602`。

**`kafka/stream/stop`**

- 请求：`sessionId?:string`（与 `all:true` 二选一；都没有 → `-32602`）。
- 返回：`{success:bool}`（恒 true；幂等）。

**`kafka/stream/pause` / `kafka/stream/resume`**

- 请求：`sessionId:string`。
- 返回：`{status:string}`（`"paused"` / `"running"`）。
- 错误：未知 sessionId → `-32000`。

**`kafka/stream/status`**

- 请求：`sessionId:string`。
- 返回：`{status:{sessionId, topic, paused:bool, totalScanned:int, totalMatched:int, filterErrors?:int, bufferSize:int, bufferCapacity:int, partitionOffsets:map<partition,int>}}`（未知 sessionId → `-32000`；`filterErrors` = `celFilter` 求值失败计数，0.1.61 新增；`bufferCapacity` = ring 容量，既有字段在此补登）。

**`kafka/stream/list`**

- 请求：`connectionId?:string`（缺省 = callKafka 自动注入的当前连接；显式空串 =
  全部连接的会话，排查视图用）。
- 返回：`{sessions:StreamStatus[]}`（按 sessionId 升序）。
- 语义：标签页刷新/重开会把 sessionId 随前端内存丢掉，孤儿会话靠本方法重新
  可见、可停（工作台流面板挂载时拉取并列出本连接内非本面板持有的会话）。

**`kafka/stream/messages`**（方法，非事件）

- 请求：`sessionId:string`、`offset:int`、`limit:int`（ring buffer 历史分页）。
- 返回：`{messages:MessageView[], total:int, offset:int}`。

### 3.7 presets 与连接状态（照 ldap/presets、ldap/connections/statuses 形态）

**`kafka/presets/list`** — 无附加字段；返回 store 持久化的消费/过滤预设列表。

**`kafka/presets/save`** — `preset: KafkaPreset`（`{id?, name, params}`，全量
对象落 store）；返回 `{success:true, preset}`（落库后的完整预设）。

**`kafka/presets/remove`** — `id:string`；返回 `{success:true}`；未知 id →
`-32000`。

**预设类型与监控方案载荷**（issue #75 补契）：`params.type` 标记预设归属
——缺省 = 消费预设（消息面板管），`"monitor"` = 监控方案（监控面板管，
保存/加载/删除复用本组方法，跨连接复用不绑 connection）；`params.monitor`
是 `type:"monitor"` 时的载荷 `{group?, topics?:string[], intervalSec?,
threshold?}`（MonitorPanel 表单快照，`intervalSec` 5–60、`threshold` 0 =
关告警）。两字段 additive：此前 sidecar 端 `ConsumeParams` 未声明该形状，
encoding/json 落盘时静默丢弃（save 返回 success 但 list 回来 `type` 缺失，
监控方案下拉恒空）；旧 sidecar 行为即此缺陷，读取方按缺省消费预设兜底。
MCP `kafka_messages_digest` 不暴露这两个参数（预设存储专用，见
consume_schema_parity_test allowlist）。

**`kafka/connections/statuses`** — 无附加字段；返回 `statuses[]`，每条含
`{connectionId, name, bootstrap, status, readOnly, connectedAt?, lastUsedAt?, error?}`，
以及 Phase 2/3 摘要：`connectionSource`（`bootstrap`|`zookeeper`）、
`schemaRegistry:{enabled:bool, provider:"confluent"|"glue"|"both"|"none",
mode?:"none"|"confluent"|"aws_glue", url?, registryName?}`（凭据不出；
`mode` 为连接表单 `schema_registry` 开关的归一值，旧连接未设开关时省略、
provider 来自自动探测；provider=both 仅出现在旧连接双配置、方法层要求显式
registry；开关=none 或未配置任何 SR 时 enabled=false 且 provider=none）、
`kerberos:{enabled:bool}`。

### 3.8 schema registry（Phase 2 Confluent 兼容 REST + Phase 3 AWS Glue）

**范围**：Confluent 兼容 REST（含 Redpanda 内置 SR）与 AWS Glue Schema
Registry 管理面（Phase 3，见文末 **Phase 3（AWS Glue）** 小节）。所有方法
`connectionId` 必填；未配置任何 SR → `-32000`
（"schema registry is not configured"）。wire format：magic byte 0 +
4 字节大端 schemaID + 载荷。`format` 取值 `avro` | `json` | `protobuf`
（大小写不敏感；SR 返回大写 `AVRO`/`JSON`/`PROTOBUF`）。

**PROTOBUF 编解码（Phase 3）**：SR PROTOBUF subject 的 `schema` 字段 =
`base64(FileDescriptorSet)`（SR 元数据事实）。解码：base64 → FDSet →
`protodesc` 动态描述符 → `dynamicpb` 动态消息 → protojson 渲染 JSON
（proto 字段名；int64/枚举的 JSON 表示与 Confluent 序列化器存在已知差异，
登记不强行对齐）。编码：protojson 反序列化 → protobuf 二进制 → wire frame。
**message 消歧**（FDSet 含多 message 时，按序）：
1. FDSet 恰含 1 个 message → 用之；
2. subject 约定匹配：剥 `-key`/`-value` 后缀取尾段，PascalCase 化后与
   message 全名尾段严格相等（如 subject `order-value` → `Order`），
   唯一命中 → 用之；
3. 仍无法唯一 → 报错列出候选 message 全名（consume 进 `decodeError`
   不中断消费；produce → `-32000`）。

**`kafka/schema/test`**

- 请求：无附加字段。
- 返回：`{ok:true, version:string, compatibleFormats:["AVRO","JSON"], subjectCount:int}`。
  `version` 为 Redpanda 内置 SR 的 `/v1/metadata/id` 版本（Confluent 无此
  端点时为空串）；`subjectCount` 为 subject 总数。
- 错误：SR 不可达 → `-32000`。

**`kafka/schema/subjects/list`**

- 请求：无附加字段。
- 返回：`subjects[]{subject:string, formats:string[], latestVersion:int?,
  compatibilityLevel?:string}`（compatibilityLevel 为该 subject 级别覆盖值，
  未覆盖时省略）。subject 按字典序。

**`kafka/schema/versions/list`**

- 请求：`subject:string`（必填，缺失 → `-32602`）。
- 返回：`versions[]{version:int, id:int, format:string}`（version 升序）。

**`kafka/schema/get`**

- 请求：`subject:string`、`version?:int`（缺省/0 = latest）。
- 返回：`{subject, version:int, id:int, schema:string, format:string,
  references?:[{name, subject, version}]}`。

**`kafka/schema/versions/compare`**

- 请求：`subject:string`、`fromVersion:int`、`toVersion:int`（均 ≥1，
  缺失 → `-32602`）。
- 返回：`{subject, from:int, to:int, hunks:[], summary:{}}`。
  `hunks[]{op:"add"|"remove"|"modify", path:string, before?:string, after?:string}`
  —— LCS 逐行 diff，相邻删除+新增归并为 `modify` 块（before/after 为
  换行拼接的行文本），`path` 为 `line <N>`（before 行号）；
  `summary{added:int, removed:int, unchanged:int, beforeLines:int, afterLines:int}`。

**`kafka/schema/compatibility/get`**

- 请求：`subject?:string`（空 = 全局级别）。
- 返回：`{level:string, scope:"global"|"subject"}`。

**`kafka/schema/compatibility/set`**（写，过 read_only）

- 请求：`subject?:string`（空 = 全局）、`level:string`
  （`BACKWARD` / `BACKWARD_TRANSITIVE` / `FORWARD` / `FORWARD_TRANSITIVE` /
  `FULL` / `FULL_TRANSITIVE` / `NONE`，大小写不敏感；`*_ALL` 归并为
  `*_TRANSITIVE`）。
- 返回：`{level:string, scope:string}`（level 为 SR 回读值）。
- 错误：read_only → `-32000`（blocked）；审计。

**`kafka/schema/compatibility/check`**

- 请求：`subject:string`、`format:string`、`schema:string`、
  `version?:int`（缺省 = latest）、`references?:[{name, subject, version}]`。
- 返回：`{isCompatible:bool, messages:string[]}`。

**`kafka/schema/register`**（写，过 read_only；非 allow_delete 级）

- 请求：`subject:string`、`format:string`、`schema:string`、`references?`、
  `normalize?:bool`（缺省 `false`；`true` 时以
  `POST /subjects/{subject}/versions?normalize=true` 注册，由 SR 归一化
  存储文本——仅 confluent 后端支持）。幂等：SR 对重复 schema 返回既有
  id。create/update 同一方法：为新 subject 注册即建第一版，为已有
  subject 注册即追加新版本（前端"克隆"= 用选中版本内容预填注册表单，
  无独立后端方法）。
- 返回：`{id:int, version:int, versionId?:string}`（version 为注册后
  latest；回读失败时为 0；`versionId` 仅 glue 后端填充）。
- 错误：read_only → `-32000`（blocked）；SR 拒绝（schema 无效/
  兼容性不过）→ `-32000`；glue 后端 + `normalize=true` → `-32000`
  （明确不支持报错，不静默忽略）；审计。

**`kafka/schema/delete`**（critical：过 allow_delete + read_only）

- 请求：`subject:string`。
- 返回：`{deletedVersions:int[]}`（软删除的全部版本号）。

**`kafka/schema/delete/version`**（critical：同上）

- 请求：`subject:string`、`version:int`（缺失 → `-32602`）。
- 返回：`{deletedVersions:int[]}`。
- 错误：read_only 或 `allow_delete=false` → `-32000`（blocked）；审计。

**Phase 3（AWS Glue）**

**registry 参数与自动探测**：全部 `kafka/schema/*` 方法请求增加可选
`registry?: "confluent"|"glue"`；缺省自动探测：`sr_url` 非空 → confluent，
`glue_region` + `glue_registry_name` 非空 → glue；**两者都配置且未显式指定
→ `-32602`** 要求显式 registry。`kafka/schema/test` 返回增加
`provider:"confluent"|"glue"`（连接未配置任何 SR 时仍为 `-32000` 业务错；
`"none"` 值仅出现在 `kafka/connections/statuses` 的 `schemaRegistry.provider`）。

**Glue manifest 字段**（与 `sr_url` 平级，留空即不启用；无 visible_when）：
`glue_region`（text）、`glue_registry_name`（text）、`glue_auth_mode`
（select：`default`|`static`，默认 `default`）、`glue_access_key_id`（text，
static 时使用）、`glue_secret_access_key`（password，**secret** binding）、
`glue_session_token`（password，**secret** binding，可选）。auth_mode 归一化
取值 `default|static`；aws-profile 凭据模式 sidecar 场景不提供
（Phase 3 后续），传 `profile` → `-32000`。

**Glue 后端语义**（Glue API 集合：ListSchemas / ListSchemaVersions /
GetSchema / GetSchemaVersion / RegisterSchemaVersion / CreateSchema /
UpdateSchema(Compatibility) / CheckSchemaVersionValidity /
DeleteSchemaVersions / DeleteSchema）：

- **subjects/list** = ListSchemas（分页聚合，上限 1000）。行形状同
  confluent；Glue 列表级无 DataFormat/版本/兼容级别 → `formats` 为空数组、
  `latestVersion`/`compatibilityLevel` 省略，`description` 为 ListSchemas
  原生字段。
- **versions/list** = ListSchemaVersions（分页聚合）+ 一次 GetSchema 取
  DataFormat。行 `id` 恒为 **0**（Glue 无数字 schemaID），`versionId` 为
  Glue GUID（`versionId?:string`，confluent 无此字段）。
- **get**：version≤0 先 GetSchema 取 LatestSchemaVersion 再
  GetSchemaVersion；返回同上（`id:0` + `versionId`）。
- **versions/compare**：拉两个版本的 schema 文本走既有 LCS diff，形状不变。
- **compatibility/get|set**：Glue 为 **per-schema** 级别、无全局——
  subject 为空 → `-32000`（"per-schema; no global level"）。set = UpdateSchema
  （需版本检查点：请求可选 `version`，缺省取 LatestSchemaVersion），返回
  回读值。兼容级别取值面归一：`NONE`/`DISABLED`/`BACKWARD`/`BACKWARD_ALL`/
  `FORWARD`/`FORWARD_ALL`/`FULL`/`FULL_ALL`（confluent 的 `*_TRANSITIVE`
  输入归并为 `*_ALL`）；未知值 → `-32000`。
- **compatibility/check** = CheckSchemaVersionValidity：**纯语法有效性校验**
  （无副作用、不做注册兼容判定，注册时由 Glue 强制）。`isCompatible`=
  Glue `Valid`；`messages[0]` 恒为无副作用说明，校验失败时附 Glue 错误。
  `version`/`references` 不参与。
- **register**：先 GetSchema 探测——schema 不存在 → CreateSchema（首个
  版本；请求可选 `compatibility` 指定初始级别，缺省 `NONE`；`references`
  为 Confluent 概念、Glue 忽略）；存在 → RegisterSchemaVersion（幂等：
  Glue 对重复定义返回既有版本）。返回 `{id:0, version, versionId}`。
  `normalize=true` → `-32000`（Glue 无归一化语义，明确报错不静默忽略，
  且不发起任何 Glue 调用）。
- **delete/version** = DeleteSchemaVersions（单版本区间）；返回
  `{deletedVersions:[version]}`（SDK 未建模被删版本号清单，按错误清单折算，
  Glue 报版本删除错误 → `-32000` 透传）。**delete**（subject 整删）=
  DeleteSchema；Glue 不返回被删版本号清单 → `deletedVersions` 为空数组。
- **凭据红线**：`glue_secret_access_key`/`glue_session_token` 仅存
  connSecrets，只进 SigV4 签名，不落日志/审计/事件。

**produce/consume/stream 的 schema 挂载**：`schema{}` 增加 `registry?`
（同上探测规则）。wire format 编解码**仅支持 Confluent**（语义与既有口径
一致，不发明 Glue wire format）：provider=glue 时 `-32000` 业务错
"schema-aware produce/consume currently supports Confluent wire format;
AWS Glue schema management is available"；双配置歧义/未知 registry →
`-32602`；未配置任何 SR → `-32000`。

### 3.10 MCP UI intent 回报（M3）

`kafka/ui/state/report`（前端 → sidecar；§6.4 事件的回报通道）：

- **intent 回报**：`{intentId, status: "applied"|"rejected", summary?,
  reason?}`。summary = `{count, truncated?, rows[≤5], anchor?, reason?}`，
  anchor 形如 `orders-p0-o42`（定位字段不截断）。未知/已过期 intentId →
  -32000；status 非 applied/rejected → -32602。
- **快照型**：无 `intentId`、`status:"snapshot"` —— `{summary:{panel?,
  topic?, count?, anchor?}}`，sidecar 覆盖最新快照。
- 返回 `{success: true}`。

### 3.9 流式会话约束（IMPL_PLAN §5.5）

- ring buffer 固定容量 **10000** 条（事件 + `kafka/stream/messages` 分页共用）；
- 并发会话上限 **20**；
- 空闲 **30 分钟**自动回收：以**客户端关注**为唯一信号——`kafka/stream/status`
  / `kafka/stream/messages` 命中即续命（工作台面板存活期间 5s 轮询 status，
  天然表达「用户还在」）；无人轮询的孤儿（标签页刷新/宿主强杀 webview 后的
  残留）即使 topic 繁忙也到点回收。被回收会话发一条 `kafka/stream/error`；
- `kafka/stream/stop` 可取消进行中的 fetch；
- fetch 错误指数退避 **500ms → 30s**；
- **read_only 策略下禁止 commit**（`ConsumeParams.commit=true` → `-32000`）。

### 3.11 cluster（集群概览，0.1.61 新增）

**`kafka/cluster/stats`**（只读）

- 请求：无附加字段。
- 语义：一次 Metadata 请求聚合出集群概览（分区健康 + 副本统计），不拨
  额外 RPC。
- 返回：`{clusterId?:string, controller:int, brokerCount:int, topicCount:int,
  internalTopicCount:int, partitionCount:int, onlinePartitionCount:int,
  offlinePartitionCount:int, underReplicatedPartitions:int, replicaCount:int,
  inSyncReplicaCount:int, outOfSyncReplicaCount:int,
  brokers[]{nodeId:int, host:string, port:int, rack?:string,
  controller?:bool, leaders:int, replicas:int, outOfSync:int,
  leaderSkew:float, replicaSkew:float}}`。`topicCount` 不含内部 topic
  （另计 `internalTopicCount`）；offline = 无 leader 或 LeaderNotAvailable；
  under-replicated = ISR 数 < 副本数；`leaderSkew` / `replicaSkew` = 该
  broker 相对均值的偏差百分比（一位小数）；`brokers` 按 nodeId 升序；
  元数据加载失败的 topic 不计入。
- 错误：连接不可用 → `-32000`。不受 read_only 限制，不审计。

### 3.12 quotas（client quotas，0.1.61 新增）

quota 实体 `QuotaEntity{user?:string, clientId?:string, ip?:string}`：字段
缺省 = 该维度不参与；给出**空串 `""`** = 该维度的 default 实体（如
`{"user":""}` = 所有用户）。

**`kafka/quotas/list`**（只读）

- 请求：无附加字段。
- 语义：DescribeClientQuotas 全量（实现注释标注 Kafka 2.6+）。
- 返回：`{quotas[]{user?:string, clientId?:string, ip?:string,
  quotas:map<string,float>}}`（键如 `producer_byte_rate`、
  `consumer_byte_rate`、`request_percentage`）；行按 user → client-id → ip
  的实体键排序。
- 错误：连接不可用 / broker 不支持 → `-32000`。不受 read_only 限制，
  不审计。

**`kafka/quotas/upsert`**（写，过 read_only）

- 请求：`user?` / `clientId?` / `ip?`（**至少一项**）、
  `quotas:map<string,float>`（键非空、值 ≥0）。
- 语义：`quotas` 是该实体的**期望全集**——列出的键设置，现有但未列出的
  键**移除**；`quotas` 为空对象 = 移除该实体全部 quota（kafbat
  upsertClientQuotas 同义）。与现状无差异时不发请求。
- 返回：`{success:true}`。
- 错误：read_only → `-32000`（blocked，先于参数校验）；实体三项全缺 /
  键为空 / 值为负 → `-32602`；broker 拒绝 → `-32000`。
- 审计：action `kafka/quotas-upsert`，target 为实体键（三个维度依次为
  `user=<值或->|client-id=<值或->|ip=<值或->`，`-` = 该维度未指定），
  detail `keys=N`。

### 3.13 ksql（ksqlDB，0.1.61 新增）

ksqlDB 服务器在连接表单配置（`ksqldb_servers` / `ksqldb_credentials`，见
§9.4）。本组方法 `connectionId` 必填且**连接须处于 active 状态**（未连接
→ `-32000` "Kafka connection is not active"）；除 `servers/list` 外
`server:string` 必填（已保存的服务器名，未知 → `-32602` "Unknown ksqlDB
server for this connection"）。凭据只在 sidecar 内存，经
`connection_secrets.ksqldb_credentials` 下发；连接带 `runtime.proxy` 时
ksqlDB 请求同样走该 SOCKS5 路由。

**`kafka/ksql/servers/list`**（只读，不发起网络请求）

- 请求：无附加字段。
- 返回：`{servers[]{name:string, url:string, auth?:string}}`（auth ∈
  `none` | `basic` | `bearer`；只含公开设置，不含凭据）。

**`kafka/ksql/info`**（只读）

- 请求：`server:string`（必填）。
- 语义：`GET /info`。
- 返回：`{version:string, kafkaClusterId:string, ksqlServiceId:string,
  serverStatus:string}`。
- 错误：ksqlDB 不可达 / 非 2xx / 响应非 JSON → `-32000`。

**`kafka/ksql/streams/list` / `kafka/ksql/tables/list`**（只读）

- 请求：`server:string`（必填）。
- 语义：执行 `LIST STREAMS;` / `LIST TABLES;`。
- 返回：`{streams[]{name, topic, keyFormat, valueFormat,
  isWindowed?:bool}}` / `{tables[]}`（行形状相同）。
- 错误：ksqlDB 返回错误表 → `-32000`（`ksqlDB: <message>`）。

**`kafka/ksql/execute`**（按语句分类：读语句直通；写语句过 read_only；
DROP / TERMINATE 另需 allow_delete + confirmTarget）

- 请求：`server:string`（必填）、`ksql:string`（**单条**语句，必填，
  ≤64 KiB）、`streamsProperties?:map<string,any>`（≤64 项，随请求下发
  ksqlDB）、`maxRows?:int`（推查询行数上限，缺省 100，1–1000）、
  `timeoutMs?:int`（执行超时，缺省 15000，1000–120000）、
  `confirmTarget?:string`（DROP / TERMINATE 的名称确认）。**无 dry-run**。
- **语句分类**（按首个关键字）：

  | 类别 | 关键字 | 通道 | 门禁 |
  | --- | --- | --- | --- |
  | 推查询 | `SELECT`、`PRINT` | `POST /query`（流式 JSON 数组），`kind:"query"` | 无 |
  | 只读语句 | `SHOW`、`LIST`、`DESCRIBE`、`EXPLAIN`、`ASSERT` | `POST /ksql`，`kind:"statement"` | 无 |
  | 销毁语句 | `DROP`、`TERMINATE` | `POST /ksql` | read_only + `allow_delete` + `confirmTarget` 与语句中的对象名**完全一致** |
  | 其他写语句 | `CREATE`、`INSERT`、`ALTER`、`PAUSE`、`RESUME`、`SET`、`DEFINE` 等 | `POST /ksql` | read_only |

  `confirmTarget` 取对象名原文（反引号已去除）：`DROP STREAM orders` →
  `orders`；`DROP TABLE IF EXISTS totals DELETE TOPIC` → `totals`；
  `TERMINATE ALL` → `ALL`；`TERMINATE <id>` / `TERMINATE QUERY <id>` →
  `<id>`（`QUERY` 只是可选修饰词，**0.1.61-beta.2 起**不再被当成确认对象：
  此前 `TERMINATE QUERY <id>` 的确认对象恒为字面量 `QUERY`）。不匹配 →
  `-32602`，审计记 `denied`（与 `confirmTopic` 同口径；beta.1 误记
  `error`），语句不会发往 ksqlDB。语句原文始终原样转发，不做改写。
- 返回：`{kind:"query"|"statement", statement:string,
  tables:KsqlTable[], truncated:bool, durationMs:long}`——`statement` 是
  **大写的首关键字**（如 `"SELECT"`），不是语句原文；
  `KsqlTable{header:string, columnNames:string[], values:any[][],
  error?:bool}`（ksqlDB 响应折算为表头 + 列名 + 行；`error:true` 的表 =
  ksqlDB 返回的执行错误，消息在 `values[0][0]`）；`truncated=true` = 推
  查询达到 `maxRows` 或 `timeoutMs` 到点被截断（返回已到达的部分行）。
  `PRINT` 输出为单列 `record` 的文本行表。
- 错误：语句为空 / 超长 / 引号或注释未闭合 / 多语句，`maxRows` /
  `timeoutMs` / `streamsProperties` 越界 → `-32602`；门禁拒绝 → `-32000`
  （blocked）；ksqlDB 的 SQL 业务错误（HTTP 400 等）**不是 RPC 错误**，以
  `error:true` 的表正常返回；连接失败 / 超时 / 其他非 2xx / 响应超过
  4 MiB → `-32000`。
- 审计（仅写语句）：action `kafka/ksql/execute/<小写关键字>`（如
  `kafka/ksql/execute/drop`），target = 服务器名（DROP / TERMINATE 追加
  `/<对象名>`）；**语句原文不进审计**（可能含 connector 密钥）。
- 已知限制：`PRINT` 单行超过 1 MiB 时被静默丢弃（评审 P3，不处理）。

### 3.14 metrics（指标 / Prometheus，0.1.61 新增）

指标设置在连接表单配置（`metrics_config` / `metrics_credentials`，见
§9.4）。本组方法 `connectionId` 必填且连接须 active（未连接 → `-32000`）。
三类数据源全部可选、可任意组合：`scrape`（每个 broker 主机上的 Prometheus
exporter）、`prometheus`（图表用的 Prometheus 服务器）、`pushgateway`
（按需推送目标）。样本形状
`MetricSample{name:string, labels?:map<string,string>, value:float}`
（NaN / ±Inf 以字符串 `"NaN"` / `"+Inf"` / `"-Inf"` 表示）。**全部方法不受
read_only 限制**（不写 Kafka）；仅 `metrics/push` 产生审计。

**`kafka/metrics/settings`**（只读，不发起网络请求）

- 请求：无附加字段。
- 返回：`{scrape?:{type, port:int, path?, ssl?:bool, auth?},
  prometheus?:{url, auth?, clusterLabel?}, pushgateway?:{url, auth?, job?},
  clusterLabel:string}`——未配置的段为 `null`；`clusterLabel` = 图表查询
  过滤的 `cluster` 标签值（`prometheus.clusterLabel`，缺省连接名；未配置
  `prometheus` 时为空串）。凭据不出。

**`kafka/metrics/cluster`**（只读）

- 请求：无附加字段。
- 语义：kafbat **inferred metrics**——由 admin API 推导的集群指标（名称 /
  标签 / HELP 文案与 kafbat 一致），不依赖任何 exporter：
  `broker_count`、`broker_bytes_disk` / `broker_bytes_usable` /
  `broker_bytes_total`（`node_id`）、`topic_count`、
  `kafka_topic_partitions`、`kafka_topic_partition_next_offset` /
  `kafka_topic_partition_oldest_offset` /
  `kafka_topic_partition_in_sync_replica` /
  `kafka_topic_partition_replicas` / `kafka_topic_partition_leader`
  （`topic`、`partition`）、`topic_bytes_disk`、`group_count`、`group_state`
  （`ConsumerGroupState` 序数）/ `group_member_count` / `group_host_count`
  （`group`）、`kafka_consumergroup_current_offset` /
  `kafka_consumergroup_lag`（`consumergroup`、`topic`、`partition`）。
- 返回：`{metrics:MetricSample[], collectedAt:long}`（unix 毫秒）。
- 错误：连接不可用 / 元数据失败 → `-32000`；log dir、消费组等子步骤失败
  时降级为缺少对应样本，不整体失败。

**`kafka/metrics/broker`**（只读）

- 请求：`brokerId:int`（必填；缺失或未知 → `-32602`）。
- 语义：该 broker 的 log dir 段统计 + exporter 抓取结果 + IO 速率。
- 返回：`{brokerId:int, segmentSize?:long, segmentCount?:long,
  bytesInPerSec?:float, bytesOutPerSec?:float, metrics:MetricSample[],
  scraped:bool, error?:string}`——`bytesInPerSec` / `bytesOutPerSec` =
  `BrokerTopicMetrics` 的 15 分钟速率；未配置 `scrape` 时 `metrics` 为空、
  `scraped:false`；抓取失败**不报 RPC 错误**，置 `error` 且
  `scraped:false`。
- 错误：参数错 → `-32602`；连接不可用 → `-32000`。

**`kafka/metrics/export`**（只读）

- 请求：无附加字段。
- 语义：inferred metrics + 全部 broker 的 exporter 样本（追加 `node_id`
  标签）合成 Prometheus 文本格式（0.0.4，按指标名分组并带 `# HELP` /
  `# TYPE`）。
- 返回：`{text:string, count:int, warnings:string[]}`（单 broker 抓取失败
  进 `warnings`，不影响其余 broker）。

**`kafka/metrics/push`**（按需推送 Pushgateway；**不过 read_only 门禁**，
产生审计）

- 请求：无附加字段。
- 语义：取 export 同款样本，剔除 Pushgateway 自身保留的指标族
  （`process_*`、`go_*`、`push_*`、`pushgateway_*`、`promhttp_*`），样本内
  的 `cluster` 标签改写为 `exported_cluster`，
  `PUT /metrics/job/<job>/cluster/<clusterLabel>`（整组替换）。
- 返回：`{success:true, pushed:int, warnings:string[]}`。
- 错误：未配置 `pushgateway` → `-32602`；Pushgateway 不可达 / 非 2xx →
  `-32000`。
- 审计：action `kafka/metrics/push`，target `<job>/<clusterLabel>`。

**`kafka/metrics/graphs/list`**（只读，不发起网络请求）

- 请求：无附加字段。
- 返回：`{graphs[]{id:string, type:"instant"|"range",
  defaultPeriod?:string, parameters[]{name:string}}}`——4 个预置图：
  `broker_bytes_disk_ts`（range，P7D）、`broker_bytes_disk`（instant）、
  `kafka_topic_partition_current_offset`（instant）、
  `kafka_topic_partition_current_offset_per_topic_ts`（range，P7D，参数
  `topic`）；未配置 `prometheus` → 空数组。

**`kafka/metrics/graphs/data`**（只读）

- 请求：`id:string`（预置图 id，未知 → `-32602`）、
  `parameters?:map<string,string>`（图声明的参数**全部必给**；多余参数或
  自带 `cluster` → `-32602`；值 ≤512 字符）、`from?` / `to?:string`
  （RFC3339）。
- 语义：`instant` 图 → `POST /api/v1/query`（`time` = `to`，缺省 now）；
  `range` 图 → `POST /api/v1/query_range`（`from` 缺省 `to` − 7 天，须早于
  `to` 且跨度 ≤366 天，否则 `-32602`；`step` = 跨度 / 200、下限 15s）。
- 返回：**Prometheus HTTP API 的原始 JSON**（`{status, data:{resultType,
  result[]}, …}`，键面以 Prometheus 为准）；Prometheus 对非法查询返回的
  400 / 422 JSON 错误体同样原样透传（不是 RPC 错误）。
- 错误：未配置 `prometheus` / 参数错 → `-32602`；Prometheus 不可达 /
  其他非 2xx / 响应非 JSON → `-32000`。

### 3.15 connect（Kafka Connect：0.1.59 引入，0.1.61 增 overview）

Connect 集群在连接表单配置（`connect_clusters` / `connect_credentials`，
见 §9.4）。本组方法 `connectionId` 必填且连接须 active（未连接 →
`-32000` "Kafka connection is not active"）；除 `clusters/list` 与
`overview` 外 `cluster:string` 必填（已保存的集群名，未知 → `-32602`）。
完整方法表见文末「Native Kafka Connect RPC extension」，配置与安全行为见
`docs/KAFKA_CONNECT.en.md`。写操作（`config/set`、
`connectors/create|delete`、`connectors/action`、`tasks/restart`、
`offsets/reset`）统一过 read_only；`connectors/delete` 与 `offsets/reset`
另需 `allow_delete` 且 `confirmConnector` 与 `connector` **完全一致**
（否则 `-32602`，审计记 `denied`——0.1.61-beta.2 起与 `confirmTopic` /
`confirmTarget` 同口径，beta.1 误记 `error`）。审计 action = 方法名（如
`kafka/connect/offsets/reset`，`connectors/action` 追加 `/<action>`），
target `<cluster>/<connector>`，不含配置与错误文本。

**`kafka/connect/overview`**（0.1.61 新增；只读，不需 `cluster`）

- 请求：无附加字段。
- 语义：全部已配置 Connect 集群的总览（worker 版本 + 连接器 / 任务计数与
  失败计数）与跨集群连接器合并列表（kafbat getConnects(withStats) +
  getAllConnectors 同义）。各集群并发查询，单个集群不可达只在自身行标
  `error`，不影响其他集群；单集群超过 2000 个连接器时该集群报错。
- 返回：`{clusters[]{name, url, version?, commit?, kafkaClusterId?,
  connectorsCount:int, failedConnectorsCount:int, tasksCount:int,
  failedTasksCount:int, error?:string},
  connectors[]{name, cluster:string, type?, state?, workerId?, trace?,
  tasks[]{id:int, state, workerId, trace?}, topics:string[],
  consumerGroup?, connectorClass?, error?, tasksCount:int,
  failedTasksCount:int}}`——连接器按 cluster → name 排序；连接器自身状态
  `FAILED` 或读取失败计入 `failedConnectorsCount`，任务状态 `FAILED` 计入
  `failedTasksCount`。
- 错误：连接未 active → `-32000`。不受 read_only 限制，不审计。

**`kafka/connect/offsets/reset`**（0.1.59 引入，0.1.61 契约表重列；
critical 门禁）

- 请求：`cluster`、`connector`、`confirmConnector`（须与 `connector`
  完全一致）。
- 语义：`DELETE /connectors/<connector>/offsets`（重置前应先停掉该
  connector，见 `KAFKA_CONNECT.en.md`）。
- 返回：`{success:true, supported:true}`；worker 不支持该端点
  （HTTP 404 / 405 / 501）→ `{success:false, supported:false,
  message:"This Kafka Connect endpoint is unavailable on this
  worker/version"}`（不把「不可用」报成成功）。
- 错误：read_only 或 `allow_delete=false` → `-32000`（blocked）；
  `confirmConnector` 缺失 / 不匹配 → `-32602`；其他 HTTP 错误 → `-32000`。
- 审计：action `kafka/connect/offsets/reset`，target
  `<cluster>/<connector>`。

## 4. ConsumeParams 完整字段表

一次性消费（`kafka/messages/consume`、`kafka/messages/export`）与流式
（`kafka/stream/start`）共用：

| 字段 | 类型 | 默认 | 说明 |
| --- | --- | --- | --- |
| `topic` | string | 必填 | 目标 topic |
| `groupId` | string? | — | 消费组 id；**与 `partitions` 互斥**（同给 → `-32602`） |
| `offsetStrategy` | enum | `latest` | `latest` / `recent` / `earliest` / `committed` / `timestamp` / `offset`；`recent` = 每分区从日志末端回退扫描窗口（max(maxScan, limit)）条起读，浏览型查询的推荐值 |
| `offsetTime` | string? | — | strategy=timestamp：RFC3339 或 unix 毫秒 |
| `partitions` | int[]? | — | 指定分区（有值时禁 `groupId`） |
| `partitionOffsets` | map<partition,int>? | — | strategy=offset 时**必填** |
| `limit` | int | 100 | 返回条数上限 |
| `timeoutMs` | int | 15000 | 扫描窗口（客户端启动/metadata 就绪另有独立预算 max(2×窗口, 12s)，不计入本值） |
| `consumeId` | string? | — | 本次消费的取消句柄（调用方生成 uuid）：非空时登记进取消注册表，`kafka/messages/consume/cancel` 可提前中断；仅一次性消费路径消费 |
| `maxScanRecords` | int | max(1000, limit×10) | 扫描上限（过滤不过 early-stop） |
| `isolationLevel` | enum | `read_uncommitted` | `read_uncommitted` / `read_committed` |
| `commit` | bool | false | true 时**禁一切过滤且必须 groupId**（否则 → `-32602`）；read_only 下拒绝 → `-32000` |
| `filter` | string? | — | 全文过滤（key+value+headers 拼接） |
| `keyFilter` | string? | — | key 过滤 |
| `valueFilter` | string? | — | value 过滤 |
| `headerFilter` | string? | — | headers 序列化后过滤 |
| `matchMode` | enum | `contains` | `contains` / `prefix` / `exact` / `regex`（非法 regex → `-32602`） |
| `fieldFilters` | FieldFilter[]? | — | 字段级过滤，见下 |
| `timestampFrom` / `timestampTo` | int? | — | 消息时间戳范围（unix 毫秒，闭区间） |
| `offsetFrom` / `offsetTo` | int? | — | offset 范围 |
| `decode` | enum | `none` | `none` / `base64`（对 valueText 的二次解码展示） |
| `decompression` | enum | — | `gzip` / `lz4` / `zstd` / `snappy`（payload 先解压再解码） |
| `schema` | object? | — | **Phase 2**：`{subject?, version?, format?}`（SR 挂载，语义见 §3.5 consume；format 取值 `avro`/`json`/`protobuf`，可空 = 按注册元数据；解码失败置 `decodeError`，不中断消费） |
| `celFilter` | string? | — | **0.1.61**：kafbat 兼容的 CEL 智能过滤器，脚本只见一个变量 `record`（`partition` / `offset` / `timestampMs` int；`keyAsText` / `valueAsText` string，key / value 为 null 时不存在；`key` / `value` = 文本是 JSON 时解析成 CEL 值（整数保持 int），否则原文本；`headers` map）。须返回 bool，≤8 KiB，单次求值成本上限 1,000,000；启用 strings / encoders 扩展。编译 / 类型错 → `-32602`（带 CEL 原始报错）；在文本 / 字段过滤**之后**对解码后的 value 求值，求值失败的记录按不匹配处理并计入 `filterErrors`；与 `commit=true` 互斥 |
| `keySerde` | enum? | `string` | **0.1.61**：key 的内置 SerDe，取值 `string` / `hex` / `base64` / `int32` / `int64` / `uint32` / `uint64` / `uuid` / `msgpack` / `protobuf-raw` / `avro-embedded` / `consumer-offsets`（大小写不敏感，空 = `string`）。先于脱敏与过滤生效，脱敏和过滤看到的是反序列化后的 key；解码失败置 `decodeError`，不中断消费 |
| `valueSerde` | enum? | `string` | **0.1.61**：value 的内置 SerDe（取值同上），在 `decode` / `decompression` 之后应用；**不可与 `schema` 同给**（`schema.subject` 非空时拒绝）；解码失败置 `decodeError`，不中断消费 |

`fieldFilters[]`：

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `source` | enum | `value` / `key` / `header` / `topic` / `partition` / `offset` / `timestamp` |
| `path` | string? | JSON path（source=value/key 且 payload 为 JSON 时按路径取值） |
| `operator` | enum | `contains` / `prefix` / `exact` / `regex` / `exists` / `not_exists` / `gt` / `gte` / `lt` / `lte` |
| `value` | string? | 比较值（exists/not_exists 可省；数值比较按数值解析） |
| `enabled` | bool | 默认 true；false 的条目跳过 |

`commit=true` 与任何过滤条件（filter/keyFilter/valueFilter/headerFilter/
fieldFilters/时间戳或 offset 范围）同给 → `-32602`（commit 与过滤互斥）。
0.1.61 起 `celFilter` 同属过滤条件（与 `commit=true` 互斥）。

**0.1.61：SerDes / 脱敏 / CEL 的处理顺序与错误码**

- 处理顺序：keySerde（key）→ decode / decompression → valueSerde →
  schema 解码（与 valueSerde 互斥）→ 脱敏 → 文本过滤 → 字段过滤 →
  celFilter。keySerde 先行使脱敏与过滤看到的是反序列化后的 key；脱敏
  先于一切过滤，过滤不能用来探测被脱敏的内容。
- **脱敏不是参数而是连接配置**：`data_masking`（§9.4）的规则在记录读出
  后、任何过滤之前对匹配 topic 的 key / value 生效，覆盖 consume / export /
  stream / MCP digest 四条出口；consume / export 响应命中时带
  `masked:true`（stream 会话状态无对应标记）。
- 内置 SerDe 取值（与 kafbat 内置 SerDe 同名）：`string`（UTF-8 文本，
  缺省）、`hex`（`0A 1B …`，大写、空格分隔）、`base64`、`int32` / `int64` /
  `uint32` / `uint64`（大端）、`uuid`（16 字节二进制 UUID）、`msgpack`
  （→ JSON）、`protobuf-raw`（无 schema 的 wire format →
  `protoc --decode_raw` 风格文本）、`avro-embedded`（内嵌 schema 的 Avro
  容器文件 → JSON，取首条记录）、`consumer-offsets`（`__consumer_offsets`
  的 key / value → JSON）。null key / 墓碑值保持 null。
- 错误码（以实现为准）：`celFilter` 编译错 / 非布尔返回 → `-32602`；
  serde 名非法、`valueSerde` 与 `schema` 冲突在实现里走业务错 `-32000`
  （`consumeSerdes` 用 `errf`，不是 `InvalidParamsError`）；SerDe 逐条
  解码失败不报 RPC 错误，置消息的 `decodeError`。

## 5. 消息形状（MessageView，二进制保真）

```
{
  "topic": string,
  "partition": int,
  "offset": int,
  "timestamp": int,
  "leaderEpoch": int?,
  "key": string?,          // UTF-8 安全预览（非法字节替换 U+FFFD）
  "keyBase64": string?,    // 恒完整
  "valueText": string?,    // UTF-8 安全预览（非法字节替换），恒有
  "valueBase64": string,   // 恒完整（base64 保真，二进制不损坏）
  "headers": map<string,string>,  // 同 key 多 header 时第 2 条起加 "#2" 序号后缀
  "committed": bool?,
  "decodeError": string?,  // 二次解码/解压/wire format 解码失败原因
  "truncated": bool,       // 单条消息体超 512KB 时截断并标记
  "schemaId": int?,        // Phase 2：ConsumeParams.schema 命中时填充
  "schemaSubject": string?,
  "schemaVersion": int?
}
```

- 单条消息体上限 **512KB**，超出截断且 `truncated:true`；
- `valueText` 恒为 UTF-8 安全预览、`valueBase64` 恒完整（二进制消息不被
  `string(record.Value)` 类直转损坏）。
- **0.1.61 注意**：指定 `keySerde` / `valueSerde`（或既有 `schema` 挂载）
  或连接级脱敏命中时，`key` / `keyBase64` / `valueText` / `valueBase64`
  反映的是**转换后**的值（SerDe 输出 / schema 解码结果 / 脱敏结果），原始
  字节不再随消息返回——需要二进制保真时不要选 SerDe。

## 6. 事件（sidecar → 宿主 notification）

### 6.1 `kafka/stream/messages`

流式消费批量推送（节流：200ms、50 条或单批序列化字节预算 4MiB——三者任一
先到即推送，预算防止单批超过 SDK 单行上限导致整批事件被丢弃）：

```
{ "sessionId": string, "messages": MessageView[], "totalScanned": int,
  "totalMatched": int, "paused": bool, "bufferSize": int }
```

`bufferSize` 是发送时点的 ring 存量快照（容量 10000）：前端据此估算因覆盖
最旧而被丢弃、未在历史分页中出现的行数。

### 6.2 `kafka/stream/error`

```
{ "sessionId": string, "error": string }
```

fetch 循环按指数退避（500ms→30s）重试，连续错误熔断后停止会话并摘除注册。
两类事件都会到达：① fetch/入口校验错误；② 空闲回收（§3.9「30 分钟无客户端
关注」）——回收时注册表移除会话并发本事件，持 sessionId 的前端应对后续
`kafka/stream/status` 的「not found」复位面板（宿主无从感知回收，此前文档
「宿主主动 stop」与实现不符，已更正）。

### 6.3 `kafka/audit`

M0 审计记录（同 ldap/audit 形状）：全部写操作 + 策略拒绝事件，
同时落 `store.AppendAudit`（audit.jsonl）并推送本事件；凭据字段
（sasl_password、tls_client_key）不进 result。MCP 写路径（M3 起）同条
携带 `source:"mcp"`（additive 字段；工作台路径不携带）。

事件与 audit.jsonl 两通道同面：

```
{ "connectionId": string, "action": string, "target": string,
  "result": "ok" | "denied" | "error", "detail"?: string, "source"?: string }
```

`result` 是折算后的三值（success→ok、blocked→denied），与 audit.jsonl
一致——事件载荷形状由 `shared/contracts/events.json` 注册表钉住
（backend/events_contract_test.go 与前端 eventContract.spec.ts 双侧对拍；
2026-10-03 修复：事件此前发原始 success|blocked，前端审计流把成功操作
全部显示为 error）。

### 6.4 `kafka/ui/intent`（MCP UI intent 通道，M3）

sidecar 收到 MCP UI 驱动类工具（`kafka_ui_search` / `kafka_ui_focus` /
`kafka_ui_select`）时下发；intent 状态表 TTL 60s、LRU 20 条：

```
{ "intentId": string, "action": "search" | "focus" | "select", "params": {} }
```

| action | params | 前端行为 |
| --- | --- | --- |
| `search` | `topic` 必填；`offsetStrategy?`、`limit?`、`filter?`、`keyFilter?`、`valueFilter?`、`headerFilter?`、`matchMode?`、`groupId?`、`partitions?[]`、`offsetTime?` | 消息面板 consume 表单填条件并触发消费 |
| `focus` | `panel`（messages \| topics \| groups \| schemas） | 切换/聚焦面板 |
| `select` | `partition`、`offset` 必填；`topic?` | 当前结果中按 partition+offset 定位并打开详情 |

前端消费统一走 `shared/frontend/uiIntent.ts` 的 `useUiIntent("kafka",
handlers)`；回报走 §3.10 的 `kafka/ui/state/report`。工具面全表与两阶段
语义见 `docs/MCP.zh-CN.md`。

事件键面已入事件契约注册表 `shared/contracts/events.json`（后端构造点
`mcp.UiIntentEventPayload`，`backend/events_contract_test.go` 与
`frontend/src/lib/eventContract.spec.ts` 双端对拍——此前 map 直构内联在
`runIntent`，键面漂移会让 intent 全家静默失效且 CI 全绿）。

## 7. 策略语义（policy.go，错误均 `-32000` blocked）

| 配置 | 效果 |
| --- | --- |
| `read_only=true` | produce / topics create/alter/delete / partitions update / groups delete / offsets reset / acls create/delete / **schema register、schema compatibility/set** 一律拒绝；**禁止 commit**。0.1.59 / 0.1.61 追加：Connect 写操作（config/set、connectors/create\|delete\|action、tasks/restart、offsets/reset）、topics clone / recreate / replication/update、groups offsets/delete、brokers config/alter、logdirs/move、acls template/create（实写）、acls csv/sync（执行）、quotas/upsert、**ksql 写语句**（DROP / TERMINATE / CREATE / INSERT / ALTER / PAUSE / RESUME / SET / DEFINE …） |
| `allow_delete=false` | topics/delete、**topics/records/clear**、groups/delete、acls/delete、**schema/delete、schema/delete/version** 额外拒绝；0.1.59 / 0.1.61 追加：**topics/recreate、groups/offsets/delete、acls/csv/sync（计划含删除项时）、ksql DROP / TERMINATE、connect connectors/delete 与 offsets/reset**；read_only 下本项无效（两者与门） |
| `confirmTopic` | topics/delete 与 topics/records/clear 必须携带与 topic 同名的确认字段，否则 `-32602`；**0.1.61：topics/recreate 同款** |
| `confirmGroup` | groups/delete 必须携带与 group 同名的确认字段（2026-09-26 补齐）；**0.1.61：groups/offsets/delete 同款**；否则 `-32602` |
| `confirmTarget` | **0.1.61**：ksql/execute 的 DROP / TERMINATE 必须与语句中的对象名完全一致，否则 `-32602`；**0.1.61-beta.2**：`TERMINATE QUERY <id>` 的对象是 `<id>` 而非 `QUERY` |
| `confirmConnector` | **0.1.59**：connect connectors/delete 与 offsets/reset 必须与 connector 完全一致，否则 `-32602` |

名称确认（上表四项）不匹配统一是 `-32602` 参数错，审计 result 统一记
`denied`（**0.1.61-beta.2**：此前 ksql/execute 与 Connect 记 `error`），且
对应操作不会发出。

**0.1.59 / 0.1.61 新增写操作门禁矩阵**（未列出的新方法均为只读，不过门禁、
不审计）：

| 方法 | read_only | allow_delete | 名称确认 | dry-run | 审计 action |
| --- | --- | --- | --- | --- | --- |
| `kafka/topics/clone` | 拒绝 | — | — | 无 | `kafka/topics-clone` |
| `kafka/topics/recreate` | 拒绝 | 拒绝 | `confirmTopic` | 无 | `kafka/topics-recreate` |
| `kafka/topics/replication/update` | 拒绝 | — | — | 无 | `kafka/topics-replication-update` |
| `kafka/groups/offsets/delete` | 拒绝 | 拒绝 | `confirmGroup` | 无 | `kafka/groups-offsets-delete` |
| `kafka/brokers/config/alter` | 拒绝 | — | — | 无 | `kafka/brokers-config-alter`（不含 value） |
| `kafka/brokers/logdirs/move` | 拒绝 | — | — | 无 | `kafka/brokers-logdirs-move` |
| `kafka/acls/template/create` | 实写拒绝 | — | — | **有**（只出计划，免门禁、不审计） | `kafka/acls-template-create` |
| `kafka/acls/csv/sync` | 执行时拒绝 | 计划含删除项时拒绝 | — | **有**（只出计划，免门禁、不审计） | `kafka/acls-csv-sync` |
| `kafka/quotas/upsert` | 拒绝 | — | — | 无 | `kafka/quotas-upsert` |
| `kafka/ksql/execute` | 写语句拒绝 | DROP / TERMINATE 拒绝 | DROP / TERMINATE 需 `confirmTarget` | 无 | `kafka/ksql/execute/<关键字>` |
| `kafka/metrics/push` | **不拒绝**（不写 Kafka） | — | — | — | `kafka/metrics/push` |
| `kafka/connect/*` 写操作 | 拒绝 | connectors/delete、offsets/reset 拒绝 | `confirmConnector` | 无 | `kafka/connect/<方法>` |

门禁与参数校验的先后：admin 族（topics clone / recreate /
replication/update、groups offsets/delete、brokers config/alter /
logdirs/move、quotas/upsert）**门禁先于参数校验**——只读连接上即使参数
不全也先报 blocked 并落审计；acls 模板 / CSV 同步、ksql、Connect 则参数
先于门禁。所有门禁拒绝都产生 `kafka/audit` 事件（result `denied`）。
`kafka/topics/analysis/*` 是只读后台扫描，只读连接亦可使用。

schema 写操作审计 action：`kafka/schema-register`、`kafka/schema-compatibility-set`、
`kafka/schema-delete`（detail 只含 subject@version/id/level，不含 schema 内容
与凭据）。topics/records/clear 审计 action：`kafka/topics.records.clear`
（detail `partitions=N`）。0.1.59 / 0.1.61 新增写操作的审计 action 见上表
矩阵最右列；其中 `brokers/config/alter` 不记 value、`ksql/execute` 不记
语句原文（都可能含密钥）。

## 8. 与实现的同步约定

- 后端方法注册表与本文件及 `IMPL_PLAN_DBX_KAFKA.zh-CN.md` §5.2 三方一致；
  `backend/internal/kafkaconn/manifest_contract_test.go` 会读取
  `manifest.json` 做七语与字段契约校验（含 Phase 2 新字段/GSSAPI 选项）。
- **机器可读契约是单一事实源**：`shared/contracts/methods.json`（现存
  100 个方法；0.1.61 为 67 → 100）。新增 / 修改方法**先改该文件**——
  `backend/contract_methods_test.go` 用 AST 断言 `main.go` Handle 的方法面
  与清单全等，并实调 verifiable 方法断言成功响应顶层键 ⊆ `keys`；
  `frontend/src/lib/methodContract.spec.ts` 断言 mock 返回键 ⊆ 同一清单。
  本文 §3 是该清单的人读版：新增方法须同时登记 `methods.json` 与本文
  （AGENTS.md 规则 2）。`validate_repo.py` 只校验仓库身份与路径，**不**
  校验文档与契约的同步——同步靠人工评审与本条约定。
- 0.1.61 新增 33 个方法的落点：§3.1（brokers ×3）、§3.2（topics ×8）、
  §3.3（groups ×2）、§3.4（acls ×3）、§3.5（messages filter/test）、
  §3.11–§3.15（cluster ×1、quotas ×2、ksql ×5、metrics ×7、connect
  overview）；`kafka/connect/offsets/reset` 为 0.1.59 既有方法，本版仅因
  契约表尾逗号变更在 diff 中重列。
- smoke（`scripts/smoke_test.py`）场景号已扩展到 S1–S20（S11 = Phase 2
  SR 场景，SR 不可达时 SKIP）；未注册方法（`-32601`）单场景 SKIP。MCP
  工具面场景 K1–K19 见 `scripts/smoke_mcp.py`、Connect 验收 C1–C7 + C5b
  见 `scripts/smoke_connect.py`（离线 + 容器场景，未注册 SKIP）。预发版
  kafka-v0.1.61-beta.1 的 Release CI 口径：S1–S20 `total=20 PASS=15
  FAIL=0 SKIP=5`、MCP 19 PASS、Connect 全 PASS。
  **0.1.61 新增方法的 smoke 覆盖由补测任务另行登记**，结果见
  `docs/PROGRESS-P-KAFKA.zh-CN.md` 的 0.1.61 条目。

## 9. manifest 连接字段（Phase 1 + Phase 2 + Phase 3(Glue) + 0.1.59 / 0.1.61 增量汇总）

条件显隐/必填采用宿主 1.1 特性 `visible_when` / `required_when`（单字段条件
`{field, one_of[]}`，无 AND 组合；宿主缺位时 optional 降级为不显隐、由
sidecar 兜底校验）。SR 后端由新增决策字段 **`schema_registry`**（select：
`none`/`confluent`/`aws_glue`，默认 `none`）统一裁决，sr_url/glue_* 降级为
对应后端的连接参数。

| key | type | binding | 默认 | visible_when | 说明 |
| --- | --- | --- | --- | --- | --- |
| display_name | text | name | "Kafka cluster" | — | 连接名（required） |
| bootstrap_servers | textarea | config | — | — | `host:port` 逗号/换行分隔（required） |
| security_protocol | select | config | PLAINTEXT | — | PLAINTEXT/SSL/SASL_PLAINTEXT/SASL_SSL |
| sasl_mechanism | select | config | PLAIN | security_protocol ∈ SASL | PLAIN/SCRAM-SHA-256/SCRAM-SHA-512/**GSSAPI**/**OAUTHBEARER**（Phase 3） |
| sasl_username / sasl_password | text / password | config / **secret** | — | security_protocol ∈ SASL | SASL 凭据；required_when 见下方矩阵（GSSAPI/OAUTHBEARER 不需要账密） |
| tls_ca_cert / tls_client_cert | textarea | config | — | security_protocol ∈ SSL | PEM |
| tls_client_key | textarea | **secret** | — | security_protocol ∈ SSL | PEM 私钥（0.1.59 起也接受 DBX 服务器上的绝对文件路径） |
| tls_insecure_skip_verify | boolean | config | false | security_protocol ∈ SSL | 仅开发用 |
| client_id | text | config | — | — | 上报 client.id |
| read_only | boolean | config | true | — | 写门禁 |
| allow_delete | boolean | config | false | read_only ∈ [false] | 删除门禁（表单仅在关闭只读后显示该开关） |
| connection_source | select | config | bootstrap | — | **bootstrap / zookeeper**（Phase 2） |
| zk_servers | textarea | config | — | connection_source ∈ [zookeeper] | `host:port[/chroot]` 逗号分隔 |
| kerberos_service_name | text | config | kafka | sasl_mechanism ∈ [GSSAPI] | GSSAPI 服务名（有默认值，不必填） |
| kerberos_realm | text | config | — | sasl_mechanism ∈ [GSSAPI] | 空则从 principal/krb5.conf 推导（可选） |
| kerberos_principal | text | config | — | sasl_mechanism ∈ [GSSAPI] | `user@REALM`；required_when 见矩阵 |
| kerberos_keytab_path | text | config | — | sasl_mechanism ∈ [GSSAPI] | keytab **文件路径**（不收内容）；required_when 见矩阵 |
| kerberos_krb5_conf_path | text | config | — | sasl_mechanism ∈ [GSSAPI] | 空则回落 `$KRB5_CONFIG` → `/etc/krb5.conf`（可选） |
| **schema_registry** | select | config | **none** | —（常显，决策开关） | **none / confluent / aws_glue**；裁决 SR 后端，none = 禁用 schema 能力 |
| sr_url | text | config | — | schema_registry ∈ [confluent] | Confluent 兼容 SR URL；required_when 见矩阵 |
| sr_username | text | config | — | schema_registry ∈ [confluent] | SR basic auth 用户名（可选） |
| sr_password | password | **secret** | — | schema_registry ∈ [confluent] | SR basic auth 密码（可选） |
| glue_region | text | config | — | schema_registry ∈ [aws_glue] | **AWS Glue 区域**；required_when 见矩阵 |
| glue_registry_name | text | config | — | schema_registry ∈ [aws_glue] | **AWS Glue registry 名称**；required_when 见矩阵 |
| glue_auth_mode | select | config | default | schema_registry ∈ [aws_glue] | **default / static**（profile 模式不提供） |
| glue_access_key_id | text | config | — | glue_auth_mode ∈ [static] | AWS Access Key ID；required_when 见矩阵 |
| glue_secret_access_key | password | **secret** | — | glue_auth_mode ∈ [static] | AWS Secret Access Key；required_when 见矩阵（凭据红线：secret binding） |
| glue_session_token | password | **secret** | — | glue_auth_mode ∈ [static] | AWS 会话令牌（可选，STS 临时凭据） |
| **oauth_token_source** | select | config | —（不声明 default） | sasl_mechanism ∈ [OAUTHBEARER] | **msk_iam / static_token**（Phase 3 OAUTHBEARER token 来源）；表单须显式选择，后端空值仍回退 msk_iam——不声明 default 是因为宿主条件求值会把 default 代入下游 visible_when，回填 msk_iam 会让 msk_region 在普通 PLAINTEXT/SCRAM 表单上幽灵必填（宿主旧版不级联可见性时直接死锁保存按钮） |
| msk_region | text | config | — | oauth_token_source ∈ [msk_iam] | MSK 集群 AWS 区域（签名 IAM token）；required_when 见矩阵 |
| msk_access_key_id | text | config | — | oauth_token_source ∈ [msk_iam] | 可选：显式覆盖 AWS 默认凭据链（与 msk_secret_access_key 成对） |
| msk_secret_access_key | password | **secret** | — | oauth_token_source ∈ [msk_iam] | 显式凭据 SK（与 AK 成对；凭据红线：secret binding） |
| msk_session_token | password | **secret** | — | oauth_token_source ∈ [msk_iam] | 可选 STS 会话令牌 |
| oauth_static_token | password | **secret** | — | oauth_token_source ∈ [static_token] | 静态 bearer token；required_when 见矩阵（凭据红线：secret binding） |
| **properties_import** | textarea | **secret** | — | —（常显，恒可选） | **粘贴 properties 导入**（Lane 3）：Kafka 客户端 properties 片段直贴对话框；语义见 §9.3 |
| **connect_clusters** | textarea | config | — | —（常显，恒可选） | **0.1.59**：Kafka Connect 集群列表 JSON 数组 `[{name,url,auth?}]`（≤16 个）；校验见 §9.4，语义见 `docs/KAFKA_CONNECT.en.md` |
| connect_credentials | textarea | **secret** | — | —（常显，恒可选） | **0.1.59**：以集群名为键的凭据对象（凭据红线：secret binding），见 §9.4 |
| **data_masking** | textarea | config | — | —（常显，恒可选） | **0.1.61**：数据脱敏规则 JSON 数组（kafbat DataMasking 形状），规则本身不含凭据；见 §9.4 |
| **ksqldb_servers** | textarea | config | — | —（常显，恒可选） | **0.1.61**：ksqlDB 服务器列表 `[{name,url,auth?}]`（≤16 个，形状校验同 connect_clusters）；见 §9.4 |
| ksqldb_credentials | textarea | **secret** | — | —（常显，恒可选） | **0.1.61**：以服务器名为键的凭据对象（凭据红线：secret binding）；见 §9.4 |
| **metrics_config** | textarea | config | — | —（常显，恒可选） | **0.1.61**：指标设置对象 `{scrape?, prometheus?, pushgateway?}`；见 §9.4 |
| metrics_credentials | textarea | **secret** | — | —（常显，恒可选） | **0.1.61**：以 `scrape` / `prometheus` / `pushgateway` 为键的凭据对象（凭据红线：secret binding）；见 §9.4 |

### 9.1 required_when 矩阵（agent I，与 sidecar 兜底校验一一对应）

| 字段 | required_when | sidecar 校验（connection/connect 与 connection/test，缺失 → `-32602`） |
| --- | --- | --- |
| sr_url | schema_registry ∈ [confluent] | `srUrl is required when schemaRegistry is "confluent"` |
| glue_region | schema_registry ∈ [aws_glue] | `glueRegion is required when schemaRegistry is "aws_glue"` |
| glue_registry_name | schema_registry ∈ [aws_glue] | `glueRegistryName is required when schemaRegistry is "aws_glue"` |
| glue_access_key_id | glue_auth_mode ∈ [static] | `glueAccessKeyId is required when glueAuthMode is "static"` |
| glue_secret_access_key | glue_auth_mode ∈ [static] | `glueSecretAccessKey is required when glueAuthMode is "static"`（session_token 恒可选） |
| sasl_username / sasl_password | sasl_mechanism ∈ [PLAIN, SCRAM-SHA-256, SCRAM-SHA-512] | `sasl username/password is required for <protocol>`（GSSAPI/OAUTHBEARER 不需要账密） |
| kerberos_principal | sasl_mechanism ∈ [GSSAPI] | `kerberosPrincipal is required for GSSAPI` |
| kerberos_keytab_path | sasl_mechanism ∈ [GSSAPI] | `kerberosKeytabPath is required for GSSAPI`（service_name 有默认值、realm/krb5 可选） |
| msk_region | oauth_token_source ∈ [msk_iam] | `mskRegion is required when oauthTokenSource is "msk_iam"`；另 OAUTHBEARER ⇒ security_protocol=SASL_SSL（违者 `OAUTHBEARER requires security_protocol SASL_SSL`），AK/SK 只给一半 → `must be provided together`（均 `-32602`） |
| oauth_static_token | oauth_token_source ∈ [static_token] | `oauthStaticToken is required when oauthTokenSource is "static_token"`（`-32602`） |

SR provider 解析以 `schema_registry` 开关为准（`resolveSchemaProvider`）：
缺省 registry 时开关 `confluent`→confluent、`aws_glue`→glue、`none`→none
（SR 禁用，schema 方法族返回 `-32000` not enabled）；显式 `registry` 参数与
开关冲突 → `-32602` 参数错。**向后兼容**：旧连接 profile 无 `schema_registry`
字段（空值）时，沿用 Phase 2/3 的自动探测回退（`sr_url` 非空 → confluent、
`glue_region+glue_registry_name` 齐备 → glue、双配置须显式 registry），
`provider="both"` 仅在旧连接出现；statuses 摘要新增 `schemaRegistry.mode`
（开关归一值，旧连接省略）。

### 9.2 宿主契约核对结论（required_when 消费，2026-09 核对）

- **schema 层**：`host/plugins/manifest.schema.json` L142-167 定义
  `fieldCondition = {field, one_of[]}`，`formField.visible_when` /
  `required_when` 同构；单字段条件、无 AND/OR 组合。
- **宿主前端消费**（`host/apps/desktop/src/lib/plugins/pluginFieldConditions.ts`）：
  `pluginFieldIsRequired` = static `required` OR 匹配的 `required_when`；
  条件匹配要求兄弟字段当前值非空且在 `one_of` 内。连接对话框据此渲染必填
  标记并阻断提交（`PluginConnectionFields` 组件），binding=password 的
  required 字段还会触发共享密码提示
  （`lib/connection/connectionPassword.ts`）。
- **宿主 Rust 核心消费**（`host/crates/dbx-core/src/plugins/host.rs`）：
  连接建立校验对「可见（visible_when 命中）+ required（required_when 命中）
  + 值为空」的字段报 `Plugin connection field '<label>' is required`，
  与前端语义镜像；隐藏字段不参与必填校验（对 MCP/import 等非对话框写路径
  友好）。
- **结论**：`required_when` 宿主已真实消费（非仅 schema 校验），manifest
  矩阵在宿主侧即生效；sidecar 的 `validateRequiredCombination`（上表右列，
  `-32602`）为纵深防御 + 非对话框写路径兜底，两者矩阵一致。
- **降级注意**：宿主 <1.1 不识别两条件时按 optional 降级（全部字段平铺、
  无前端必填拦截），此时 sidecar 兜底校验仍保证必填组合不缺（规则 3
  "宿主 1.1 特性 optional 降级"的落地形态）。

### 9.3 粘贴 properties 导入（Lane 3，properties_import）

对标 Confluent 插件「粘贴即连」：用户把 Kafka 客户端 properties 片段直接
粘进连接对话框的 `properties_import` 字段，保存/测试时 sidecar 解析并合并
进结构化连接字段。

- **凭据红线**：字段 binding 为 **secret**——粘贴文本（可能内嵌
  jaas/basic.auth 密码）交宿主 secret binding 托管（宿主本地库明文落盘、
  靠数据目录权限防护）、仅在
  connection/connect|test 时经 `connection_secrets.properties_import` 下发
  明文到 sidecar，插件不持久化、不进日志/审计。**config 通道中的同名键
  一律不消费**（防非对话框写路径明文持久化，`props_test.go` 有回归）。
- **解析语法**（`backend/internal/kafkaconn/props.go`，java.util.Properties
  语义子集）：`#`/`!` 注释行；第一个未转义 `=` / `:` / 空白为分隔符；
  行尾奇数反斜杠续行（续行前导空白跳过）；`\t \n \r \f \\ \uXXXX` 转义
  （非法 `\u` 保守保留原文）；重复键后者覆盖；空值键跳过不覆盖表单值。
- **映射表**（paste-wins：粘贴非空值覆盖表单值；取值面外的值整键忽略）：
  `bootstrap.servers`→bootstrap_servers；`security.protocol`→security_protocol；
  `sasl.mechanism`→sasl_mechanism；`sasl.jaas.config`→按机制提取
  （PLAIN/SCRAM→sasl_username + sasl_password(secret)；GSSAPI→principal/
  keyTab；OAUTHBEARER 无映射目标，token 须走表单 oauth_token_source）；
  `sasl.kerberos.service.name`→kerberos_service_name；
  `ssl.endpoint.identification.algorithm`（none→tls_insecure_skip_verify）；
  `ssl.truststore.certificates`→tls_ca_cert；`ssl.keystore.certificate.chain`→
  tls_client_cert；`ssl.keystore.key`→tls_client_key(secret)；
  `schema.registry.url`→sr_url + schema_registry=confluent；
  `basic.auth.credentials.source`（仅 USER_INFO 支持）+
  `basic.auth.user.info` / `schema.registry.basic.auth.user.info`→
  sr_username + sr_password(secret)；`client.id`→client_id。
  **Java keystore 路径类键**（`ssl.truststore.location/password`、
  `ssl.keystore.location/password`、`ssl.key.password` 等）没有对应字段
  （TLS 走 PEM 内联模型），进忽略清单。
- **合并时机**：发生在 `NormalizeProfile`/`Validate`/
  `validateRequiredCombination` 之前——粘贴驱动的 SASL_SSL + jaas 凭据
  组合直接通过 required_when 兜底校验；半粘贴（缺凭据等）仍按矩阵报
  `-32602`。
- **解析摘要**：`kafka/connections/statuses` 每连接新增可选
  `propertiesImport: {mapped, mappedKeys?, ignored, ignoredKeys?}`（仅计数
  与键名，值一律不透出）；未使用导入时省略。工作台连接面板对当前连接
  展示「已映射 N 项 / 已忽略 M 项」。

### 9.4 JSON 型服务设置与脱敏（0.1.59 Connect / 0.1.61 ksqlDB、指标、脱敏）

三组 HTTP 服务设置（Connect、ksqlDB）与指标设置共用「JSON 文本框 + 可选
secret 凭据对象」的形态。校验发生在 `connection/connect|test`，非法即
`-32602` **拒绝连接**（不静默忽略——防拼写错误悄悄关掉认证或脱敏）；
未配置时全部可选，旧行为不变。

- **`connect_clusters` / `ksqldb_servers`**（形状同构）：JSON 数组
  `[{name, url, auth?}]`，每连接 ≤16 个、整体 ≤256 KiB。`name` 唯一且匹配
  `^[A-Za-z0-9_.-]{1,128}$`；`url` 仅 `http` / `https`，禁止 userinfo、
  query、fragment、`..` 路径与超过 2048 字符（可含反向代理基础路径，结尾
  `/` 去除）；`auth` ∈ `none`（缺省）| `basic` | `bearer`。**凭据不得写进
  URL**。
- **`connect_credentials` / `ksqldb_credentials`**（secret binding，≤1 MiB）：
  以服务名为键的对象，键必须是已配置的服务名；值为
  `{username?, password?, bearerToken?, tlsCaCert?, tlsClientCert?,
  tlsClientKey?}`。`basic` 必须给 username + password；`bearer` 必须给不含
  换行的 token；mTLS 必须证书与私钥成对。TLS 值接受 PEM 或 **DBX 服务器上
  的绝对路径**（0.1.59 起限普通文件 ≤1 MiB，私钥路径同样只走 secret
  binding）。HTTP 请求拒绝重定向、忽略环境代理；连接带 `runtime.proxy`
  时走该 SOCKS5 路由。
- **`metrics_config`**（≤64 KiB，未知字段拒绝）：`{scrape?, prometheus?,
  pushgateway?}`，三者皆缺 = 未启用。
  - `scrape{type?, port:int, path?, ssl?:bool, auth?}`：每个 broker 主机上
    的 Prometheus exporter，抓取地址
    `<http|https>://<broker host>:<port><path>`；`type` 仅 `prometheus`
    （缺省；**JMX 需 JVM，不支持**），`port` 1–65535，`path` 缺省
    `/metrics`（须以 `/` 开头、无 query）。
  - `prometheus{url, auth?, clusterLabel?}`：图表用的 Prometheus 服务器；
    `clusterLabel` = 预置图查询里 `cluster="..."` 的取值，缺省连接名
    （≤256 字符）。
  - `pushgateway{url, auth?, job?}`：按需推送目标；`job` 缺省 `kafbat`
    （仅字母 / 数字 / 下划线）。
  - 三段 `url` 校验同上（仅 http(s)、禁 userinfo / query / fragment）；
    三段 `auth` ∈ `none`（缺省）| `basic` | `bearer`，凭据放
    **`metrics_credentials`**（secret binding，≤1 MiB）：以 `scrape` /
    `prometheus` / `pushgateway` 为键，值形状同上。
- **`data_masking`**（config；kafbat DataMasking 形状）：JSON 数组，每项
  `{type:"MASK"|"REPLACE"|"REMOVE", fields?:string[] |
  fieldsNamePattern?:string, topicKeysPattern?:string,
  topicValuesPattern?:string, replacement?:string,
  maskingCharsReplacement?:string[4]}`。
  - `type` 语义：`MASK` = 按字符类别替换（大写 / 小写 / 数字 / 其他分别
    换成 `maskingCharsReplacement[0..3]`，缺省 `["X","x","n","-"]`，空白
    分隔符保留）；`REPLACE` = 整值换成 `replacement`（缺省
    `***DATA_MASKED***`）；`REMOVE` = JSON 对象里移除该字段（非 JSON 值
    换成 `null`）。
  - 字段选择：`fields` 或 `fieldsNamePattern` 二选一（同给报错）；都不给
    = 该值全部字段。载荷是 JSON 对象 / 数组时逐字段处理并按序应用全部
    命中规则，否则只用首条命中规则的字符串策略。
  - 生效范围：`topicKeysPattern` / `topicValuesPattern`（至少给一个）匹配
    的 topic 的 key / value；pattern 为**全串匹配**正则（Go RE2 语法，不支持
    lookahead 等 Java 特性）。null key / 墓碑值保持 null。
  - **作用时机**：记录读出后、任何过滤（文本 / 字段 / CEL）之前；覆盖
    consume / export / stream / MCP digest（见 §4）。规则非法（JSON 结构
    错、未知字段、type 非法、正则编译失败等）→ `connection/connect|test`
    直接 `-32602`。
  - 已知限制：**不覆盖 headers**（评审 P3，不处理）。


## Native Kafka Connect RPC extension

See [Kafka Connect](KAFKA_CONNECT.en.md) for configuration and safety behavior.
All methods below use the existing JSON-RPC transport and connection lifecycle.
`connectionId` is required; `cluster` is the saved Connect cluster name (except
`kafka/connect/clusters/list`). `connector` identifies a connector resource.

| Method suffix under `kafka/connect/` | Additional input | Result |
| --- | --- | --- |
| `clusters/list` | none | `clusters[]` (public settings only) |
| `overview` | none (added in 0.1.61; no `cluster`) | `clusters[]` (worker version, connector/task and failure counts, per-cluster `error`), `connectors[]` across all clusters |
| `test` | none | `version`, `commit`, `kafkaClusterId` |
| `connectors/list` | none | `connectors[]`, including per-row errors |
| `connectors/get` | `connector` | `connector` |
| `config/get` | `connector` | `config`, `sensitiveKeys` |
| `config/set` | `connector`, `config` | operation result |
| `plugins/list` | none | `plugins[]` |
| `plugins/config` | `plugin` | `definitions[]` |
| `config/validate` | `plugin`, `config`, optional existing `connector` | `errorCount`, `fields[]` |
| `connectors/create` | `connector`, `config` | operation result |
| `connectors/delete` | `connector`, `confirmConnector` | operation result |
| `connectors/action` | `connector`, `action` | operation result |
| `tasks/restart` | `connector`, non-negative `taskId` | operation result |
| `offsets/reset` | `connector`, `confirmConnector` | operation result |

`config` is a string-valued JSON object. `action` is `pause`, `resume`, `stop`,
`restart`, `restart-all` or `restart-failed`. Operation results contain `success`,
`supported`, and optional `message`; `supported:false` means no successful mutation.
Invalid input uses -32602 and operational failures use the existing -32000 mapping.
No new event names, Host API permissions, plugin IDs or MCP tools are introduced.

Gating: every mutation (config/set, connectors/create|delete|action, tasks/restart,
offsets/reset) is refused on a read-only connection; connectors/delete and
offsets/reset additionally require `allow_delete` and a `confirmConnector` that
exactly matches `connector` (otherwise -32602). Audited as the method name with
target `<cluster>/<connector>`, never configuration or error text. Connection
settings (`connect_clusters` / `connect_credentials`) and the 0.1.61 `overview`
method are documented in §9.4 and §3.15 above.
