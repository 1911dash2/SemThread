# REST API 与 MCP Agent 集成开发手册

SemThread 通过同一套应用层与领域内核，同时提供 **一站式对话问数接口（`/v1/ask`）**、**三级渐进披露原子接口（`/v1/semantic/*`）** 以及 **Agent-Native MCP 协议（`stdio` 与 `/v1/mcp`）**。

---

## 1. 核心 REST API 一览

| 端点 | 方法 | 用途与说明 |
| :--- | :---: | :--- |
| `/v1/ask` | `POST` | 一站式自然语言问数（Top-8 五路分流、无状态澄清、2 轮 Reflection 自愈、Track-2 黄牌兜底、隔离文档归因） |
| `/v1/semantic/discover` | `POST` | **Stage 1**：混合 RRF 检索 Top-K（默认 8）150 字富化语义卡片 |
| `/v1/semantic/inspect/{object_fqn}` | `GET` | **Stage 2**：按需展开指标完整契约、允许维度/分位数白名单、合法 Join 边与字典采样 |
| `/v1/semantic/compile` | `POST` | **Dry-Run 试算**：确定性编译 `SemanticDSL` 为目标方言 SQL（不执行查数，返回 `Zero-Join` 与校验状态） |
| `/v1/semantic/execute` | `POST` | **Stage 3**：编译并执行取数（支持租户 RBAC、RLS 行级过滤自动注入与 TTL 缓存；超 50 行明细落盘返回 `artifact_id`） |
| `/v1/semantic/track2-execute` | `POST` | 执行外部 Agent 提交的探索 SQL，强制经过 6 道 AST 安检员与跨 CTE PII 污点拦截 |
| `/v1/artifacts/{artifact_id}` | `GET` | 按只读指针读取超过 50 行的明细结果集 |
| `/v1/mcp` | `POST` | MCP JSON-RPC 2.0 HTTP 端点 |

---

## 2. 无状态澄清（Clarification）与多租户 RLS 调用示例

### 2.1 发起问数与处理多义点选

```bash
# 第一轮：触发澄清
curl -s -X POST http://localhost:8000/v1/ask \
  -H "Content-Type: application/json" \
  -d '{"question": "11月换电渗透率是多少", "dialect": "duckdb"}'

# 返回 status="clarify_required", clarification_token="...", clarification_choices=[...]
# 第二轮：前端/Agent 携带原 token 与用户点选的 object_fqn 无状态继续
curl -s -X POST http://localhost:8000/v1/ask \
  -H "Content-Type: application/json" \
  -d '{
    "question": "11月换电渗透率是多少",
    "clarification_token": "<token>",
    "selected_fqn": "power_swap.metric.swap_habit_ratio"
  }'
```

### 2.2 传递租户 RBAC 与行级数据权限（RLS）

```bash
curl -s -X POST http://localhost:8000/v1/semantic/execute \
  -H "Content-Type: application/json" \
  -d '{
    "dsl": {
      "metrics": ["swap_cnt"],
      "dimensions": ["city"],
      "time_range": {"start": "2026-11-01", "end": "2026-11-30"}
    },
    "tenant": {
      "tenant_id": "east_region",
      "user_id": "ops_alice",
      "row_filters": {"city": "上海市"},
      "allow_pii": false
    }
  }'
```

---

## 3. 作为 MCP Server 挂载到 AI Agent

### 方式 A：本地 `stdio` 模式（适合 Cursor / Claude Desktop / 本地 Agent CLI）

```json
{
  "mcpServers": {
    "semthread": {
      "command": "/path/to/SemThread/.venv/bin/semthread",
      "args": ["mcp", "--config", "/path/to/SemThread/semthread.yaml"]
    }
  }
}
```

### 方式 B：HTTP JSON-RPC 模式（适合服务端多 Agent 网关并发调用）

直接向 `POST http://localhost:8000/v1/mcp` 发送标准 MCP JSON-RPC 2.0 请求（支持 `initialize`、`tools/list`、`tools/call`）：
* `discover_semantic_cards`
* `inspect_semantic_contract`
* `compile_semantic_dsl`
* `execute_semantic_query`
* `execute_guarded_track2`
