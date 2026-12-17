# SemThread

> **面向 AI Agent 的轻量级、无状态大数据平台语义层网关**  
> `Git/YAML 声明式契约 (SSOT)` + `进程内存双缓冲 Semantic DAG` + `ES 8.x+ / 本地混合 RRF 原子索引` + `基于 sqlglot AST 的 7 方言确定性编译器` + `双轨制六道 AST 安检员`

---

## 核心特性

* **彻底去图库化、去文档切块化**：每个指标/参数化模板以 `object_fqn` 为唯一主键投影为 150 字富化卡片，支持 `content_sha256` 差量更新；业务背景文档物理隔离至独立索引，仅用于出数后归因解释。
* **确定性防扇出与零幻觉编译（Track 1）**：支持 `trino / doris / starrocks / spark / hive / duckdb / postgres` 7 大方言及 `native / hive / iceberg / paimon` 4 类表格式；覆盖 5 步拆 CTE、`cte_dim_spine` 多事实表对齐、Tier-2 字典解析 `Zero-Join` 维表消除、裸分桶键内推保护，以及同环比、半可加期末快照、滚动窗口、自适应漏斗、二次嵌套分档、白名单分位数、Flat-CTE 后置窗口 6 大扩展算子。
* **受控兜底与安全护栏（Track 2）**：针对 10%~15% 长尾探索查询，经由 `sqlglot` 六道 AST 安检员（只读/LIMIT/分区/裸分桶/多表 Join 三项风控/跨 CTE PII 污点追踪），支持最多 2 轮无损 Reflection 自愈与强制前端黄牌提示。
* **严格分层架构（Hexagonal + DIP）**：`domain`（零外部 I/O 依赖）→ `application`（Zero-LLM 用例）→ `orchestration`（原生 Pydantic FSM）→ `infrastructure` & `entrypoints`（FastAPI / Playground / MCP / Typer CLI），已通过静态 AST 架构守卫测试。

---

## 定位与上层 Agent 集成模式

SemThread 并非通用的多轮对话机器人，而是面向复杂业务 Agent 的**外挂式语义层插件 / 数据查询底座**（对标 Cube / dbt Semantic Layer，针对 AI Agent 原生优化）：

* **职责边界**：**上层复杂 Agent 负责“想”**（管理长对话历史、指代消解、复杂任务拆解与最终归因汇报）；**SemThread 负责“算得准、查得稳”**（无状态单次查数，保证口径不漂移、Join 不扇出、方言确定、权限与 PII 不越界）。
* **两种接入方式**：
  1. **粗粒度托管模式（REST `POST /v1/ask`）**：适合轻量或固定工作流型 Agent。上层只需传入拆解好的单个自然语言子问题，SemThread 内部自动完成「混合检索 → LLM 五路决策 → 编译/安检 → 执行」。
  2. **细粒度工具链模式（MCP Server：`POST /v1/mcp` / stdio）**：适合本身已具备强推理与规划能力的复杂 Agent。上层 Agent 直接挂载并按**三级渐进式披露**调用原子工具，**SemThread 内部不走对话大模型路由（Zero-LLM），无双重 LLM 耗时与超时叠加风险**：
     * `discover_semantic_cards`：检索 Top-8 约 150 字富化指标卡片（极低 Token 消耗）；
     * `inspect_semantic_contract`：按需展开目标指标的完整契约、允许维度与 Join 边；
     * `compile_semantic_dsl` / `execute_semantic_query`：提交结构化 `SemanticDSL`，确定性编译并安全执行；
     * `execute_guarded_track2`：长尾探索 SQL 走六道 AST 安检与跨 CTE PII 污点拦截执行。

---

## 产品全景架构

### 1. 四层六边形分层架构（依赖倒置 DIP）

![SemThread 四层六边形架构与依赖倒置全景图](docs/assets/semthread-architecture.svg)

### 2. 在线查询五路分流与双轨制数据流

![在线查询五路分流与双轨制数据流图](docs/assets/semthread-dual-track-flow.svg)

### 3. 代码目录结构

| 层级 | 目录 | 职责与依赖边界 |
| :--- | :--- | :--- |
| **领域核心层** | `src/semthread/domain/` | 契约模型、内存 DAG、时间水位、三级字典、`sqlglot` 编译器、Track-2 安检员、`Protocol` Ports（仅依赖 stdlib / `pydantic` / `sqlglot`） |
| **应用层** | `src/semthread/application/` | 富化卡片构建、三级披露查询、RBAC/RLS、缓存、Artifact 隔离、提案治理、SHA256 同步与 DDL 熔断（零 LLM） |
| **编排层** | `src/semthread/orchestration/` | 五路分流问数状态机、无状态澄清令牌、离线提炼与飞轮、`verified_queries` 黄金评测器 |
| **适配器层** | `src/semthread/infrastructure/` | YAML 仓库、ES 8.x+ / 本地 RRF 索引、DuckDB / SQLAlchemy 多引擎、湖仓元数据探查、OpenAI / 启发式 LLM、配置与 Demo 造数 |
| **接入与装配** | `src/semthread/entrypoints/` & `bootstrap.py` | FastAPI 网关、`/playground` 调试台、MCP Server、Typer CLI、唯一依赖注入装配根 |

---

## 3 分钟快速启动

```bash
# 1. 创建环境并安装依赖
python3 -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"

# 2. 初始化内置换电业务 DuckDB Demo 数仓与索引
semthread init --demo

# 3. 校验 DAG、引擎 EXPLAIN 静态验真并跑通黄金评测门禁 (Recall@8 >= 96%, Silent Error < 1%)
semthread check && semthread eval

# 4. 启动服务并打开可视化调试台 http://localhost:8000/playground
semthread serve
```

---

## 文档导航

### 使用与架构手册
0. [产品全景架构与数据流设计](docs/guides/00_产品全景架构与数据流设计.md)
1. [5 分钟极速体验指南](docs/guides/01_快速上手指南_5分钟极速体验.md)
2. [YAML 语义契约编写与建模手册](docs/guides/02_YAML语义契约编写与建模手册.md)
3. [大数据平台多引擎与 ES 8.x+ 生产部署指南](docs/guides/03_大数据平台多引擎与ES8生产部署指南.md)
4. [REST API 与 MCP Agent 集成开发手册](docs/guides/04_REST_API与MCP_Agent集成开发手册.md)
5. [后续演进与可优化方向](docs/guides/05_后续演进与可优化方向.md)

### 架构设计蓝图与演进方案
* [面向 Agent 的大数据平台语义层：V2 平台化演进与集成方案](docs/面向Agent的大数据平台语义层_V2平台化演进与集成方案.md)
* [面向 Agent 的大数据平台语义层：工业界范式与平台化设计（V1 原始蓝图）](docs/面向Agent的大数据平台语义层_工业界范式与平台化设计.md)
* [用户画像与业务运营：Agent 化数据平台架构与演进设计](docs/用户画像与业务运营_Agent化数据平台架构与演进设计.md)
