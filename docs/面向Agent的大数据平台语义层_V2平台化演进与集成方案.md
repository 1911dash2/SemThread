# 面向 Agent 的大数据平台语义层：V2 平台化演进与集成方案

> **文档定位**：本文档承接 V1 原始架构蓝图 [面向Agent的大数据平台语义层_工业界范式与平台化设计.md](面向Agent的大数据平台语义层_工业界范式与平台化设计.md)，结合当前 **SemThread** 已落地代码实现，系统梳理**从 V1 蓝图到当前基线的对齐情况**、**作为上层复杂 Agent 外挂底座的集成架构**，以及**将「业务语义资产中心（YAML + ES）」解耦独立演进的平台化落地方案**。

---

## 一、从 V1 蓝图到当前实现基线的演进对齐

V1 蓝图侧重阐述“去切块 RAG + YAML SSOT + ES 8.x+ RRF + `sqlglot` 编译器”的理论范式；当前 SemThread 代码库已完成核心 MVP 闭环，并在以下关键设计上完成了升级落地：

| 维度 | V1 原始蓝图描述 | 当前代码实现基线 | 关键代码位置 |
| :--- | :--- | :--- | :--- |
| **代码架构** | 分层模块化设计 | 严格四层六边形架构（Hexagonal + DIP）：`domain`（零外部 I/O）← `application`（Zero-LLM）← `orchestration` ← `infrastructure` & `entrypoints` | [ports.py](../src/semthread/domain/ports.py)、[bootstrap.py](../src/semthread/bootstrap.py) |
| **在线路由分流** | 四路分流 | 升级为**五路决策**（`FILL_DSL` / `ASK_CLARIFY` / `COMPOSE_ATOMS` / `DIMENSION_OUT_OF_BOUNDS` / `REJECT_TO_TRACK2`），新增维度越界拦截与用户确认下钻 | [ask_orchestrator.py](../src/semthread/orchestration/ask_orchestrator.py)、[contracts.py](../src/semthread/orchestration/contracts.py) |
| **编译与算子** | 5 步拆 CTE + 4 大扩展算子 | 支持 7 大 SQL 方言（`trino / doris / starrocks / spark / hive / duckdb / postgres`）、4 类表格式（`native / hive / iceberg / paimon`）、Zero-Join 维表消除及 **6 大扩展算子** | [compiler.py](../src/semthread/domain/compiler.py) |
| **Track-2 安全护栏** | AST 安全检查 | 六道 AST 安检（只读、`LIMIT`、分区、裸分桶、多表 Join 风控、跨 CTE PII 污点追踪）+ 最多 2 轮无损自愈 + 前端黄牌提示 | [guardrail.py](../src/semthread/domain/guardrail.py) |
| **Agent 接入协议** | REST API 服务化 | 同时提供 **REST API**（`/v1/ask`、`/v1/discover` 等）、**MCP Server**（stdio 与 `POST /v1/mcp`）及 Typer CLI | [app.py](../src/semthread/entrypoints/api/app.py)、[server.py](../src/semthread/entrypoints/mcp/server.py) |
| **零依赖开发态** | 依赖外部 ES 与数仓 | 内置 DuckDB 2.0 换电 Demo 数仓、`LocalHybridSearchAdapter`（BM25 + 向量 RRF）与 `HeuristicOfflineLLMAdapter`，支持无外部组件 5 分钟启动 | [local_hybrid.py](../src/semthread/infrastructure/search/local_hybrid.py)、[heuristic_adapter.py](../src/semthread/infrastructure/llm/heuristic_adapter.py) |

---

## 二、核心定位与上层复杂 Agent 集成架构

### 2.1 职责边界：为什么不做成多轮聊天机器人？
SemThread 的工程定位是**面向复杂业务 Agent 的“外挂式语义层插件 / 数据查询底座”**：
* **上层复杂 Agent 负责“想”**：维护多轮对话历史、处理指代消解、消化超长背景上下文、拆解复杂多步分析任务，并在拿到数据后结合业务知识做最终汇报。
* **SemThread 负责“算得准、查得稳”**：保持网关**完全无状态（Stateless）**——每次请求独立处理（仅在触发 `ASK_CLARIFY` 时通过 HMAC 签名 `clarification_token` 实现无状态点选衔接），保证指标口径不漂移、Join 不扇出、方言确定、RBAC/RLS 与 PII 不越界。

### 2.2 双接入模式选型与超时/稳定性风控

```text
┌──────────────────────────────────────────────────────────────────────┐
│                         上层复杂业务 Agent                            │
│        (多轮对话上下文管理 / 长文本需求拆解 / 多步规划 / 报告生成)      │
└───────────────────┬──────────────────────────────┬───────────────────┘
                    │                              │
      [模式 A：粗粒度托管]                    [模式 B：细粒度 Zero-LLM]
      REST POST /v1/ask                      MCP (stdio / POST /v1/mcp)
                    │                              │
                    ▼                              ▼
        ┌───────────────────────┐      ┌───────────────────────────────┐
        │  AskOrchestrator FSM  │      │      SemThreadMCPServer       │
        │  (内部调用 LLMPort)    │      │  (仅依赖 SemanticLayerService) │
        │  检索 → 五路决策 →     │      │  1. discover_semantic_cards   │
        │  最多2轮自愈 → 执行    │      │  2. inspect_semantic_contract │
        └───────────┬───────────┘      │  3. compile / execute_dsl     │
                    │                  │  4. execute_guarded_track2    │
                    │                  └──────────────┬────────────────┘
                    └──────────────┬──────────────────┘
                                   ▼
                 sqlglot 确定性编译 / AST 安检 / 数仓执行
```

1. **优先推荐 MCP 模式（Zero-LLM 链路）**：
   * `SemThreadMCPServer` 仅依赖 `SemanticLayerService`（应用层 **Zero-LLM**，内部不发起任何对话大模型调用）。
   * 召回阶段仅使用 Embedding 向量 + BM25 RRF；编译阶段完全依赖 `sqlglot` AST 确定性规则；即使长尾走 `execute_guarded_track2`，探索 SQL 也由上层 Agent 生成后送入 SemThread 做六道 AST 安检。
   * **收益**：彻底消除“上层 Agent LLM → 网关内部路由 LLM”的双重耗时与超时叠加风险，响应确定性最高。
2. **REST `/v1/ask` 适用场景与风控**：
   * 适用于轻量化客户端、固定工作流或调试台，内部会调用 `LLMPort`（默认对话超时 60s、Embedding 30s，加上数仓查询超时 30s）。
   * 生产使用时建议：`chat_model` 选用高并发低延迟小模型、非必要时传 `include_attribution=false` 省去摘要 LLM 调用、并在上层客户端预留充足超时时间。

### 2.3 MCP 工具链顺序约束与长文本入口优化
* **MCP 工具调用顺序强约束**：当前 MCP 5 个工具以扁平列表暴露，仅靠描述引导与 `error_contract` 报错回退，无法 100% 防止上层模型跳步盲猜直接调用 `execute_semantic_query`。后续可从三方面加固：
  1. **服务端无状态 `contract_token` 门禁**：`inspect_semantic_contract` 返回契约时签发含 `object_fqn` 与版本指纹的 HMAC Token，`execute_semantic_query` 强制验签放行；
  2. **工具粒度合并**：合并 `compile_semantic_dsl` 与 `execute_semantic_query`（通过 `dry_run` 参数控制），减少大模型编排失误；
  3. **调用方编排约束**：在上层 Agent 的 Skill / Prompt 或工作流状态机中固化 `discover → inspect → execute` 顺序。
* **长文本入口前置拆解**：若直接面向 `/v1/ask` 的前端存在大段背景文本或多问题并列诉求，可在 `AskOrchestrator` 前增加可选的 **Query Rewrite / 子问题拆解** 节点，避免长文本噪音稀释 BM25 + 向量召回精度。

---

## 三、业务语义资产中心（YAML + ES）的解耦与演进设计

### 3.1 为什么可以解耦？YAML 与 ES 的真实职责分工
在当前架构中，很多人容易把 `catalog/`（YAML）和 ES 混为一谈。实际上两者的职责严格分离：
* **ES / 向量库**：只是**单向派生的只读检索加速视图**，仅存储 ~150 字富化卡片（供 Stage 1 召回）与物理隔离的业务归因文档，以及 `sql_template_valid` 熔断标记位。清空后随时可从上游重建。
* **`catalog/`（YAML SSOT）**：同时承载两项职责——① **变更审计与索引同步源**；② **运行时加载构建内存 `SemanticDAGSnapshot`，驱动 `sqlglot` 防扇出与 Zero-Join 编译**。

得益于 [ports.py](../src/semthread/domain/ports.py) 定义的 `CatalogSourcePort` 与 `SearchIndexPort`，`YAML + ES` 本质上是存储与检索层的默认适配器，可按企业基础设施成熟度分两步解耦：

1. **形态 A（轻量解耦：独立业务语义 Git 仓库）**：将 `catalog/` 剥离为独立的业务 Git 仓库（按业务域分目录评审与 CI/CD），SemThread 通过 `catalog_dir` 挂载并接收同步 Webhook。
2. **形态 B（彻底解耦：对接企业现有指标平台与统一检索中台）**：将 SemThread 收敛为纯粹的 **“无状态语义编译 + 安全执行网关”**；在 `infrastructure/` 下新增适配器实现 `CatalogSourcePort`（从企业指标平台拉取契约构建内存 DAG）与 `SearchIndexPort`（直连现有检索服务）。
   * **必须守住的两条约束**：外部平台映射需补齐表粒度、`1:N / N:1` Join 基数、分区/分桶键与 PII 标记；DDL 变更导致 `EXPLAIN` 失败时，仍需通过 `set_card_valid(fqn, False)` 回调外部检索服务完成秒级熔断。

### 3.2 业务语义资产中心的四源收敛模型
当资产中心独立后，其维护的语义数据并非纯靠人工手写，而是由 **4 类不同频率的上游输入源**汇聚而成。为防止多源并发覆盖冲突，应采用 **“字段级所有权切分 + Staging 提案队列 + 单一出口同步”**：

| 上游输入源 | 采集方式 | 唯一可写字段域（Field Ownership） | 合入策略 |
| :--- | :--- | :--- | :--- |
| **① 物理元数据** | `MetadataHarvester` 主动探查（`INFORMATION_SCHEMA` / 分区水位）+ 数仓 DDL Webhook | `physical_hints`（列、分区键、分桶键、表格式、`pii_columns`） | 客观事实自动 Patch；删列致 `EXPLAIN` 失败则熔断并生成修复提案 |
| **② 口径与模型定义** | 平台人工建模 + `semthread draft` 历史 SQL 反推初稿 | `joins`、`dimensions`、`measures`、`metrics` 计算公式 | 带乐观锁版本号（`version`）+ `EXPLAIN` 验真，人工审批合入 |
| **③ 线上使用飞轮** | 点选澄清卡同义词反馈 + `flywheel` 溢出 SQL 提炼 | `synonyms`、`verified_queries`（仅增量追加）或新指标草案 | 先落 Staging 提案队列，验真并审批后晋升 |
| **④ 业务背景文档** | 运营公告 / Wiki / 飞书文档同步 | `business_docs`（以 `doc_id` 为主键，完全独立） | 物理隔离存储，仅用于出数后归因解释 |

* **单一出口铁律**：4 类上游只允许写入统一的资产中心目标源（支持从 Git YAML 演进为 **Web 配置表单 + MySQL/Postgres**），再由**目标源 → `sync` 流水线 → 检索库 & 内存 DAG** 单向差量同步，禁止上游各自直接写检索库。

### 3.3 替代向量数据库与前端调试台演进
* **替代 ES 的向量库适配**：基于 `SearchIndexPort` 扩展 `Milvus` / `Qdrant` / `pgvector` 时，目标库需支持**标量过滤**（`domain`、`sql_template_valid=true`）并尽量保留 **BM25 + 向量 RRF 混合检索**能力，确保精确业务术语不漏召回。
* **工程与 UI 待完善项**：
  * 将 [playground.py](../src/semthread/entrypoints/api/playground.py) 升级为包含语义目录浏览、DAG 血缘、Zero-Join 拆解透视、Track-2 安检审计与图表渲染的完整控制台；
  * 修复 `tests/e2e/test_cli_mcp_and_eval.py` 复制 `catalog/` 时未排除 `_proposals/` 导致的测试隔离问题。
