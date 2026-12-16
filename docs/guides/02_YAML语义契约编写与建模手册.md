# YAML 语义契约编写与建模手册

在 SemThread 中，YAML 不是给人看的“说明书”，而是**代码级唯一真值（SSOT）**。系统启动时将其解析为进程内存双缓冲 `SemanticDAGSnapshot`，并在 `search` 索引中投影为不切块的 150 字原子“富化对象卡片”。

---

## 1. 目录组织规范

```text
catalog/
├── <domain>/                  # 业务域目录，如 power_swap/、trade/
│   └── *.yml                  # 语义模型、指标、参数化模板、verified_queries
├── docs/                      # 业务背景文档目录（物理隔离，仅用于出数后归因解释）
│   └── *.yml
└── _proposals/                # 暂存审批池（semthread draft / flywheel / DDL 修复建议落盘于此）
```

---

## 2. 核心结构说明（`semantic_models` 与 `metrics` 解耦）

### 2.1 `semantic_models`（物理表绑定与原子度量）

```yaml
version: 1
domain: power_swap

semantic_models:
  - name: swap_order
    label: "换电订单"
    table: paimon.dws.dws_power_swap_order_1d   # 支持 1/2/3 段式联邦表名
    primary_entity: order_id
    time_dimension: order_date
    grain_type: summary                         # summary | detail
    physical_hints:
      storage_engine: paimon                    # native | hive | iceberg | paimon
      partition_col: dt
      bucket_cols:
        - {col: city_code, type: INT}
    joins:
      - name: city_dim
        target_table: dim.dim_city_info
        relationship: many_to_one
        sql_on: "swap_order.city_code = city_dim.city_code"
    dimensions:
      - name: order_date
        type: time
        expr: "swap_order.dt"
      - name: city
        label: "城市"
        expr: "city_dim.city_std_name"
        lookup_binding:                         # Tier-2 动态字典：不硬编码城市清单
          dim_table: dim.dim_city_info
          key_col: city_code
          key_type: INT
          label_col: city_std_name
          alias_cols: [city_short_name]
          strip_suffixes: ["市", "省"]
          fact_foreign_key: city_code
      - name: brand
        label: "品牌"
        expr: "swap_order.brand_code"
        value_mappings:                         # Tier-1 低基数静态枚举
          "蔚来": "nio"
          "乐道": "alps"
    measures:
      - name: swap_cnt
        label: "换电次数"
        agg: sum
        expr: "swap_order.swap_order_cnt"
```

### 2.2 `metrics`（单表与跨表派生指标）

* **单表指标**：`type: simple`（绑定 `measure: model.measure`）或 `type: ratio`
* **跨物理表派生比率**：`type: derived_ratio`，编译器自动将各事实表拆成独立预聚合 CTE，再以 `cte_dim_spine` 去重骨架对齐，彻底杜绝 `1:N` 扇出膨胀。
* **核心 KPI 锁死**：设置 `immutable: true`，编译器硬禁止查询时注入 `filter_modifiers` 或 `quantile` 篡改口径。
* **双原子可组合契约**：同时设置 `composable_entity`（如 `city_period`）与 `time_alignment.mode`，用于校验两个原子指标能否安全组合计算比率。

### 2.3 `parameterized_metric_templates`（白名单受控参数化模板）

针对分位数（P50/P90/P95）或局部下钻分析场景，显式声明白名单：
* `grain_type: detail`（或 `sketch_type: quantile_state`）：编译器拒绝在无草图的 `summary` 表上强算分位数；
* `allowed_filter_dims`：仅授权列表内维度允许作为 `filter_modifiers`；
* `allowed_quantiles`：限制合法分位点集合。

---

## 3. 半自动冷启动与审批上架流程

无需从零手写全部 YAML：

```bash
# 1) 从历史 SQL 文件和物理表自动提炼 candidate YAML 草稿至 catalog/_proposals/
semthread draft --sql-file history_queries.sql --tables dws.dws_power_swap_order_1d --domain power_swap

# 2) 查看待审提案
curl http://localhost:8000/v1/admin/proposals

# 3) 审核通过后自动校验 EXPLAIN、合入正式目录并双缓冲热切换内存 DAG
curl -X POST http://localhost:8000/v1/admin/proposals/<proposal_id>/approve
```
