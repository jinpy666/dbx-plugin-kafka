# 特性与方案对比

这是一份定位对比，不是性能、价格或安全审计报告。第三方产品的功能会随版本、平台、
插件和商业计划变化；“—”表示该能力不是该方案的核心内置体验，“外部工具”表示通常
需要命令行、插件或额外配置。对第三方产品的标注以公开产品定位为依据，建议在选型前
按目标平台和具体版本复核。

## 能力矩阵

| 能力 | Kafka Studio | kcat / kafkacat | kafka-console-consumer / producer | kafka-ui（Provectus） | AKHQ | Conduktor | Offset Explorer |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 图形化连接管理 | 内置 | — | — | 内置 | 内置 | 内置 | 内置 |
| Topic/分区/配置巡检 | 内置 | 命令行元数据 | — | 内置 | 内置 | 内置 | 内置 |
| 消息消费与检索 | 工作台 + MCP | 命令行 | 命令行 | 内置 | 内置 | 内置/计划相关 | 内置 |
| 消息生产 | 工作台 + MCP（≤64 KiB/条） | 命令行 | 命令行 | 内置 | 内置 | 内置/版本相关 | 内置/版本相关 |
| 过滤/字段级检索 | 多通道过滤 + JSON path 投影 | 需自行管道/脚本 | 需自行管道/脚本 | 基础过滤 | 基础过滤/版本相关 | 内置/版本相关 | 基础过滤 |
| 流式消费（暂停/恢复/导出） | 内置（JSON/CSV 导出） | 手动管道 | 手动重定向 | 版本相关 | 版本相关 | 内置/版本相关 | 版本相关 |
| 消费组 lag 与 offset 重置 | 内置 + 受控重置 | 命令行/外部脚本 | 命令行（重置工具） | 内置 | 内置 | 内置/版本相关 | 内置 |
| ACL 管理 | 内置（受确认门约束） | 命令行 | kafka-acls CLI | 部分/版本相关 | 内置/版本相关 | 内置/版本相关 | 内置/版本相关 |
| Schema Registry | Confluent + AWS Glue，参与解码 | 无内置 | 无内置 | Confluent | Confluent | 内置/版本相关 | 版本相关 |
| 压缩/解码（gzip/lz4/zstd/snappy、Base64） | 内置 | 部分内置/需脚本 | 需配置 | 版本相关 | 版本相关 | 内置/版本相关 | 版本相关 |
| 只读/删除确认策略 | 内置（readOnly、allowDelete、两阶段） | 需人工约束 | 需人工约束 | 需配置/权限体系 | 需配置/角色体系 | 内置/计划相关 | 需人工约束 |
| AI/MCP 自动化工具 | 内置（11 工具，两阶段写） | — | — | — | — | — | — |
| 数据脱敏 | 内置（连接级 `data_masking`：MASK / REPLACE / REMOVE，先于一切过滤） | — | — | 版本相关 | — | 内置/计划相关 | — |
| 内置 SerDes / CEL 智能过滤 | 内置（12 种内置 SerDes + kafbat 兼容 CEL 过滤，0.1.61 起） | 版本相关 | 版本相关 | 版本相关 | 版本相关 | 内置/计划相关 | — |
| 集群运维（统计总览、topic 克隆/重建、副本数变更、日志目录、broker 配置、quota） | 内置（管理面板，0.1.61 起） | 命令行/外部脚本 | 命令行工具 | 版本相关 | 部分/版本相关 | 内置/计划相关 | — |
| Kafka Connect / ksqlDB / 指标 | 内置（Connect 0.1.59 起；ksqlDB 与 Prometheus 指标 0.1.61 起；JMX 指标不支持） | — | — | 版本相关 | 版本相关 | 内置/计划相关 | — |
| 认证矩阵（TLS、SASL PLAIN/SCRAM、Kerberos、OAUTHBEARER、MSK IAM） | 内置 | 内置/配置相关 | 配置相关 | 配置相关 | 配置相关 | 内置/版本相关 | 配置相关 |
| DBX 宿主 secret binding | 原生 | — | — | — | — | — | — |
| 七语插件界面 | 内置 | — | — | 社区翻译/版本相关 | 版本相关 | 内置/计划相关 | — |

## kafbat UI 对标清单（0.1.61）

参照 kafbat UI **v1.5.0**（kafbat/kafka-ui，Apache-2.0；与上表「kafka-ui
（Provectus）」列不是同一项目）逐项对照，状态与
`docs/KAFBAT_PARITY.en.md`（贡献者维护的 tracker，证据与下一道门以它为准）
保持一致：

- **Done**：已实现，并有单测 / 冒烟或真机实测证据；
- **已有待对比**：插件原本就有该能力，尚未与参照逐项核对，不宣称完全对齐；
- **Partial**：部分实现，或经 DBX 宿主间接提供；
- **Pending**：未实现，列入后续里程碑。

| 能力 | 状态 | 说明 / 依据 |
| --- | --- | --- |
| 多 Connect 集群、TLS/mTLS、basic/bearer 认证 | Done（0.1.59） | `connect_clusters` / `connect_credentials`；宿主 secret binding 安装验收待完成 |
| 连接器 / 插件 / 配置发现、校验、增改删 | Done（0.1.59） | `kafka/connect/*`；smoke C2 / C3 / C7 |
| 连接器与任务状态、失败任务隔离 | Done（0.1.59） | smoke C5 |
| pause / resume / stop、各 restart 变体、任务重启、offset 重置 | Done（0.1.59） | offset 重置与删除需 allow_delete + 名称确认 |
| 连接器 → topic / 消费组导航 | Done（0.1.59） | Connect 面板与 Topic 工具栏互通 |
| 全集群总览（worker 版本、连接器 / 任务 / 失败计数、connector class、搜索排序、CSV 导出） | Done（0.1.61） | `kafka/connect/overview`；smoke C5b |
| 只读、破坏性确认、脱敏 / 审计（Connect） | Done（0.1.59） | smoke C6 |
| Topic / broker / 消费组 / 配置 / ACL 巡检与基础变更 | 已有待对比 | 既有套件；宣称对齐前需核对参照行为 |
| 集群统计、topic 克隆 / 重建、副本数变更、日志目录列表 / 迁移、broker 配置修改 / 重置 | Done（0.1.61） | `kafka/cluster/stats`、`kafka/topics/{clone,recreate,replication/update}`、`kafka/brokers/{config/alter,logdirs,logdirs/move}` |
| 消费组 lag 总览、topic→消费组、offset 删除、活跃生产者、topic 分析 | Done（0.1.61） | `kafka/groups/{lag,offsets/delete}`、`kafka/topics/{groups,producers/list,analysis/*}` |
| ACL 模板（consumer / producer / streams）与 CSV 导出 / 同步；client quota | Done（0.1.61） | `kafka/acls/{template/create,csv/export,csv/sync}`、`kafka/quotas/*` |
| 集群 / broker / topic 指标、Prometheus 图表 / 导出 / Pushgateway | Done（0.1.61） | `metrics_config` / `metrics_credentials`、`kafka/metrics/*`；仅 Prometheus exporter |
| JMX 指标 | **Pending**（不支持） | JMX 需要 JVM；当前只支持 Prometheus exporter 抓取 |
| 消息浏览 / 生产 / 流式 / 导出与既有过滤 | 已有待对比 | 既有套件 |
| CEL 智能过滤（消费 / 导出 / 流式 / MCP digest）+ 测试端点 + 失败计数 | Done（0.1.61） | `celFilter`、`kafka/messages/filter/test` |
| 前进 / 后退 / tailing seek 对齐 | 已有待对比 | Message milestone |
| 后端脱敏（MASK / REPLACE / REMOVE，先于一切过滤） | Done（0.1.61） | `data_masking`；不覆盖 headers |
| Schema 浏览 / 注册 / 兼容性 / 删除与现有编解码 | 已有待对比 | 既有套件 |
| 其余 Schema Registry 认证、references 与 subject 策略 | **Pending** | Schema milestone |
| 内置 key/value SerDes（hex / base64 / int / uint / uuid / msgpack / protobuf-raw / avro-embedded / `__consumer_offsets`） | Done（0.1.61） | `keySerde` / `valueSerde` |
| Protobuf 文件 SerDe（本地 .proto）与 MirrorMaker 2 内部 SerDe | **Pending** | Codec milestone |
| 自定义 Java SerDe JAR 兼容 | **Pending** | 需可选的托管 JVM |
| ksqlDB 查询、命令与流 / 表浏览 | Done（0.1.61） | `ksqldb_servers` / `ksqldb_credentials`、`kafka/ksql/*` |
| 云认证 / 托管服务差距 | **Pending** | 需对照真实托管环境验收，本地 mock 不足 |
| 多集群、动态配置与文件导入 | Partial | 经 DBX 宿主连接流程提供；无替代 secret store |
| API 文档与 MCP 面 | Partial | 经插件 RPC / MCP 提供，覆盖面需另行对比 |
| 审计历史 / 导出 / 集成与发现集成 | Partial（评估待定） | 需核对参照实现 |
| UI 登录与按用户资源 RBAC | 宿主侧缺口 | 需改 DBX 核心 / SDK，不在插件范围；只读开关不是 RBAC |
| HEL1 签名包的安装 / 重启 / 持久化 / 资源 / 回滚验收 | **Pending** | 隔离的 DBX Web 0.6.69 验收门之后再放量 |

## 定位差异

- **kcat / kafka-console-consumer / kafka-console-producer**：脚本化、轻量、适合
  CI 和管道串联；没有持久连接上下文、过滤要自己写管道、误操作没有确认门。
  Kafka Studio 不替代它们做胶水脚本，而是把日常检查和受控操作放进可视界面与
  权限边界内。
- **Kafka Web UI（kafka-ui、AKHQ 等）**：独立部署的 Web 服务，适合团队共享
  只读观测；需要额外部署、端口和账号体系。Kafka Studio 是宿主内插件，连接、
  凭据（secret binding）和界面跟随 DBX 工作台，无需单独运维一套服务。
- **Conduktor / Offset Explorer 等商业桌面工具**：功能面广、部分能力随商业
  计划分层。Kafka Studio 的差异化在“宿主一体 + MCP 自动化 + 诚实的安全门”：
  AI 客户端经 MCP 复用已保存连接，写路径强制两阶段确认并落审计。
- **DBX 插件家族中的位置**：SSH 终端管主机与文件，Files 管文件系统与对象存储，
  LDAP 管目录，Kafka Studio 管 Kafka 集群——各插件通过 DBX 宿主复用连接、
  凭据与工作台桥接，不重复实现彼此的协议。

## 如何选择

- 只需要一次性脚本化读写：kcat 或 kafka-console-* 最轻量。
- 团队需要一个独立部署的共享 Web 控制台：kafka-ui、AKHQ 值得评估。
- 需要大规模数据管道的商业治理/监控：关注 Conduktor 的对应版本能力。
- 已在使用 DBX，或希望让 AI 在明确的权限边界内查询与受控操作 Kafka：
  Kafka Studio 把连接、凭据、界面和 MCP 自动化放进同一套宿主体系。
