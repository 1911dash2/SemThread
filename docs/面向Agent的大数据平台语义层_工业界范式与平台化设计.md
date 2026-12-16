# 面向 Agent 的大数据平台语义层：工业界范式与“去折腾”平台化架构设计

> **文档定位**：本文档系统总结工业界在构建“面向 AI Agent 的大数据语义层（Agentic Semantic Layer）”时的方案演进、踩坑教训与最新收敛范式，针对 **“整理文档/元数据/历史 SQL 切块做向量 RAG 极度折腾、增量同步易投毒、最后一公里手拼 SQL 易扇出算错”** 三大核心痛点，提出一套 **纯现代轻量平台化架构（彻底去图库化、彻底去文档切块化）**：
> **`Git 托管声明式 YAML 契约 + 进程内存语义关系图 + Elasticsearch 8.x+ 原子对象混合索引 + 基于 sqlglot 多方言 AST 的确定性语义编译器`**。
>
> **阅读指南**：既可作为 **企业数据平台构建全公司多 Agent 共享语义层底座的工程蓝图**，也可作为 **资深 AI Agent / 数据架构师面试的深度专题杀手锏**（与《用户画像与业务运营_Agent化数据平台架构与演进设计.md》无缝配套）。

---

## 第一章：破除迷思 — 为什么“文档/SQL 切块 RAG”在大数据场景下又折腾又算不准？

### 1.1 传统“切块向量 RAG”应用在数仓场景的四大工程死穴

很多团队做数据 Agent 的第一反应是照搬知识库问答套路：**“收集飞书口径文档、表 DDL、注释、历史 SQL → 文本切块（Chunking）→ Embedding 存向量库 → 混合召回 + Rerank → 塞进 Prompt 让大模型现写 SQL”**。这套链路在真实大数据生产中几乎必败，根源在于四大结构性死穴：

1. **切块（Chunking）撕裂严密的数据逻辑**：
   - 非结构化文章少看一段不影响大意，但一个业务指标的定义横跨“分子过滤条件、分母基准表、主外键关联基数（`1:1` 还是 `1:N`）、分区裁剪格式”。一旦按 500 字切块，召回了分子漏了分母、或召回了主表漏了维表关联条件，大模型就会自由脑补出“语法全对、数字全错”的幻觉 SQL。
2. **向量相似度无法区分“高相似物理表与微差口径”**：
   - 数仓里充斥着 `dws_order_v1`（已废弃）、`dws_order_tmp`（临时表）、`dws_order_1d`（正式生产表），以及 `order_create_dt`（下单日）与 `order_pay_dt`（支付日）。它们在稠密向量空间的余弦相似度往往高达 `0.95 ~ 0.98`，通用 Embedding 和小参数 Reranker 极难分辨谁才是官方权威真值。
3. **增量更新与“历史脏切片投毒”噩梦**：
   - 数仓每天都在演进（表删改字段、枚举值扩充、旧口径废弃）。一旦上游表结构变了，散落在向量库里的几十个飞书文档切片和上百条历史旧 SQL 切片根本无法精准定位清理，持续作为 Few-shot“投毒样本”诱导大模型写出过期错代码，维护团队陷入无休止的洗库折腾。
4. **最后一公里依然是“概率拼装 SQL”，无法免疫扇出膨胀与比率误算**：
   - 即便 RAG 侥幸把需要的 DDL 和文档全召回对了，最终仍靠大模型临场手拼复杂多表 SQL。面对两张 `1:N` 事实表按公共维度合查（裂谷陷阱 Chasm Trap / Fan-out 数据翻倍），或对按日比率直接求 `AVG` 算术平均，大模型极易翻车。

### 1.2 工业界语义层四大流派全景对标

近两年海内外数据巨头与头部开源社区经历了从“非结构化 RAG”向“结构化语义契约 + 编译执行”的明确转向：

| 方案流派 | 典型代表 | 核心做法 | 真实优劣势与适用结论 |
| :--- | :--- | :--- | :--- |
| **流派 1：传统切块 RAG 流派** | 早期 Vanna / DIY LangChain SQL RAG | 文档 + DDL + 历史 SQL 切片向量化，召回塞入 Prompt 让 LLM 现写 SQL | **维护极重、准确率波动大**；现已退居二线，仅适合查纯文本业务制度说明，不宜承担核心指标与选表。 |
| **流派 2：重型属性图本体流派** | 企业定制图数据库语义图谱 / Palantir Ontology | 在独立图数据库中维护“语义节点 + 物理表/列/任务副本节点”双层图 | **过重且易双源脑裂**：需单独运维图库集群并把数据地图的表/血缘双写同步一份；若无编译器仍得靠 LLM 手拼 SQL。 |
| **流派 3：声明式 YAML / Semantic Views 流派** *(当前工业界主流共识)* | **Snowflake Cortex Analyst (YAML)**、**dbt MetricFlow**、**Cube**、**Databricks Metric Views** | 用结构化 YAML 显式声明表映射、Join 基数、原子度量、指标公式、同义词与 `verified_queries` 黄金问答 | **高确定性、Git 版本化管控、零切块烦恼**；核心难题在于存量数万张表如何低成本冷启动生成 YAML。 |
| **流派 4：纯现代轻量平台化范式** *(本方案演进终态)* | **Git YAML 契约 + 内存语义图 + ES 8.x+ 原子混合索引 + `sqlglot` AST 编译器 + 离线提炼工厂** | 彻底去图库化、彻底去文档切块化；离线用 AST+LLM 从高频 SQL 提炼 YAML，在线用 ES 原子召回 + 主 LLM 公式消歧 + `sqlglot` 确定性编译多引擎 SQL | **运维更省、检索精准、防扇出与跨方言可控**；但需避免一上来重资产过度设计，推荐从极简 MVP 演进落地。 |

#### 自研轻量 `sqlglot` 内核 vs 开源语义引擎选型对比（为什么不只是直接用 MetricFlow / Cube？）

| 选型路径 | 研发投入 | 多方言与自定义算子边界 | 真实痛点与适用建议 |
| :--- | :--- | :--- | :--- |
| **直接采用 `dbt MetricFlow` / `Cube`** | 低（开箱即用） | **受限于固定语义模型与渲染器**：难以深度改造 Track-2 AST 联合风控、Doris `RoaringBitmap` 位图代数、PII 跨 CTE 污点追踪与裸 INT 分桶谓词裁剪。 | 适合指标体系已标准化在 dbt 且无多引擎深度定制诉求的团队。 |
| **基于开源语义引擎二次开发** | 中高 | 需持续跟随上游版本并深度侵入底层查询规划器，定制成本接近重写编译核心。 | 适合已有专门 BI 基础架构团队长期维护。 |
| **Day-1 极简 MVP（受控参数化 SQL 模板）** | **极低（1~2 周）** | 仅覆 30 个高频指标、现有数据库检索 + 人工黄金评测集，用 Jinja/SQL 模板快速验证 Agent NLU 真实准确率。 | **冷启动首选起点**：先跑通价值闭环，收集真实失败样本再决定是否升级架构。 |
| **自研轻量 `sqlglot` AST 编译器** *(本方案)* | 中（约 1,500~2,500 行核心代码） | 专注 **“1:N 拆 CTE + 维度骨架 Spine + 动态字典转码 + 领域插件（Bitmap/TGI/污点追踪）”** 受控子集，不重造整套 BI 引擎。 | **当 MVP 暴露出多表扇出、多引擎差异与合规硬护栏刚需时，ROI 最优的演进选择。** |

### 1.3 语义层持续演进的三条主线与 Day-1 极简 MVP 起步路径

> **反过度设计原则**：切忌在尚未用小规模黄金样本验证 Agent 意图识别准确率前，就一口气上马 ES 混合检索 + 内存图谱 + 多 Agent 编排。推荐先以 **「30 个高频核心指标 + 现有关系库元数据检索 + 少数参数化 SQL 模板 + 100 条人工标注评测集」** 跑通端到端可用性，再依据真实线上失败分布（多表扇出、同义黑话冲突、长尾溢出）渐进激活下述三线演进：

| 演进主线 | 工程定位与核心动作 | 关键取舍与反模式红线 |
| :--- | :--- | :--- |
| **主线 1（首选，优先做）：补语义建模 + 受控参数化模板** | 将反复溢出的高频查数固化进 YAML：补齐公共一致性维度、合法 `JOIN ON` 路径；核心 KPI 锁死口径（`immutable: true`），对分析型度量配置显式白名单参数化模板（如 `allowed_filter_dims` + `allowed_quantiles`）。 | **禁止以“参数化”之名允许查询时篡改官方核心 KPI 的内部过滤条件**，杜绝同一 KPI 名称算出两套矛盾口径。 |
| **主线 2（进阶，克制做）：锁死入口可控扩展编译器** | 为**已注册语义对象**增加更丰富的单步计算与单层窗口原语（跨方言 P50/P90 分位数、`top_n_per_group` 分组内 TopK、`share_of_total` 占比、帕累托累计占比等）。 | **反模式红线**：绝不允许用户或 LLM 绕过注册语义对象自由拼表或手写任意子查询——**AST 构造入口 100% 来自已注册语义对象**，否则编译器就退化成毫无治理价值的 SQL 模板引擎。 |
| **主线 3（兜底，强风控）：受控 Text2SQL + 黄牌 + 回流闭环** | 仅承接占 10%~15% 的低频长尾探索查询；注入同层验证外键图谱（区分加工血缘）与多表 Join AST 风控；前端显式挂“非语义层标准口径”黄牌提醒，并按双门槛去噪聚类回流为 Git YAML PR。 | **禁止把优化主链路覆盖率的指望押注在“放开 LLM 自由写 SQL”上**，也不允许无脑派发未去噪的垃圾建模工单。 |

---

## 第二章：YAML 在语义层到底做什么？— 强类型语义契约与内存语义图

### 2.1 YAML 的本质：不是“说明书”，而是“代码级语义契约（SSOT）”

在现代语义层中，**YAML 的存在就是为了直接消灭 80% 折腾的“文档整理、文本切块和脏向量清洗”工作**。它承担五项非结构化文档无法替代的职责：

1. **白名单降噪（免除全量表索引）**：企业 20,000+ 张表里 85% 是贴源 ODS 表、ETL 中间临时表和历史备份表，根本不该暴露给 Agent。YAML 只声明那 **10%~15% 的黄金公共层（DWD/DWS/ADS/DIM）模型**，直接把检索噪音砍掉一个数量级。
2. **锁死 Join 路径与关联基数（`many_to_one` / `one_to_many` / `one_to_one`）**：显式规定表与表之间唯一合法的关联键与基数关系，彻底剥夺大模型靠列名瞎猜 Join 的空间。
3. **解耦“单表原子度量（Measures）”与“跨表业务指标（Metrics）”**：物理表里不需要预先存储算好的比率列；单表只声明基础可加原子（如订单数、低分单数、客诉单数），顶层 `metrics` 可跨多个语义模型自由组合派生比率，查询时动态现算。
4. **原地挂载业务同义词与枚举映射（`synonyms` & `value_source`）**：业务黑话（如“换电渗透率”、“乐道 → `alps`”）直接作为结构化字段挂在对应指标或维度上，无需额外维护外部黑话词表。
5. **原地绑定黄金验证问答（`verified_queries`）**：借鉴 Snowflake Cortex 核心设计，把业务认可的典型“自然语言问法 ↔ 标准语义 DSL”直接写进同一个 YAML 文件。**当底层表结构变动时，模型、指标、同义词、黄金示例同生共死、原子级同步更新或熔断，彻底根治向量库旧 SQL 切片“尸毒难清”的顽疾。**

### 2.2 生产级声明式 YAML 规范示例（支持跨物理表复合指标）

注意下面规范中 **`semantic_models`（绑定物理表与原子度量）** 与 **`metrics`（可跨表组合的业务指标）** 的清晰解耦：

```yaml
# semantic_catalog/power_swap/swap_experience_and_complaint.yml
version: 1
domain: power_swap

semantic_models:
  # 语义对象 1：换电履约订单模型
  - name: swap_order
    label: "换电订单"
    description: "用户完成电池更换履约产生的核心订单事实模型"
    table: dws.dws_power_swap_order_1d
    primary_entity: order_id
    time_dimension: order_date
    physical_hints:                                         # 物理裁剪契约（对业务完全透明，仅编译器读取）
      storage_engine: paimon
      partition_col: dt
      bucket_cols:
        - {col: city_code, type: INT}
      sort_keys: [dt, city_code]
    joins:
      - name: city_dim
        target_table: dim.dim_city_info
        relationship: many_to_one
        sql_on: "swap_order.city_code = city_dim.city_code"
    dimensions:
      - name: order_date
        label: "订单日期"
        type: time
        expr: "swap_order.dt"
        grains: [day, week, month]
      - name: city
        label: "城市"
        synonyms: ["所属城市", "发生城市", "城市名称"]
        type: categorical
        expr: "city_dim.city_std_name"
        lookup_binding:                                     # 中高基数维表字典自动同步（禁止在 Git 手写 300+ 城市列表）
          dim_table: dim.dim_city_info
          key_col: city_code
          key_type: INT
          label_col: city_std_name
          alias_cols: [city_short_name]                     # 自动兼容“沪/上海/上海市” -> 310000
          fact_foreign_key: city_code
      - name: brand
        label: "品牌"
        synonyms: ["车型品牌", "用户品牌"]
        type: categorical
        expr: "swap_order.brand_code"
        value_mappings:                                     # 低基数（<20值）稳定枚举允许原地声明
          "蔚来": "nio"
          "乐道": "alps"
          "onvo": "alps"
    measures:
      - name: swap_cnt
        label: "换电次数"
        agg: sum
        expr: "swap_order.swap_order_cnt"
      - name: total_energy_cnt
        label: "加电总次数"
        agg: sum
        expr: "swap_order.swap_order_cnt + swap_order.public_charge_cnt"

  # 语义对象 2：换电客诉工单模型（另一张独立的 1:N 事实表）
  - name: swap_complaint
    label: "换电客诉工单"
    description: "换电场景下受理的用户投诉与异常反馈工单事实模型"
    table: dwd.dwd_power_swap_complaint_di
    primary_entity: complaint_id
    time_dimension: complaint_date
    physical_hints:
      storage_engine: iceberg
      partition_col: create_dt                              # 不同事实表分区名不同，编译器自动屏蔽差异
      bucket_cols:
        - {col: city_code, type: INT}
    joins:
      - name: city_dim
        target_table: dim.dim_city_info
        relationship: many_to_one
        sql_on: "swap_complaint.city_code = city_dim.city_code"
    dimensions:
      - name: order_date
        label: "日期"
        type: time
        expr: "swap_complaint.create_dt"
        grains: [day, week, month]
      - name: city
        label: "城市"
        type: categorical
        expr: "city_dim.city_std_name"
        lookup_binding:
          dim_table: dim.dim_city_info
          key_col: city_code
          key_type: INT
          label_col: city_std_name
          alias_cols: [city_short_name]
          fact_foreign_key: city_code
    measures:
      - name: valid_complaint_cnt
        label: "有效客诉单量"
        agg: count_distinct
        expr: "CASE WHEN swap_complaint.is_valid = 1 THEN swap_complaint.complaint_id END"

metrics:
  # 指标 1：单模型内比率指标
  - name: swap_habit_ratio
    label: "换电习惯占比"
    synonyms: ["换电比例", "换电占加电比重"]
    description: "统计周期内用户换电次数占公共加电总次数（换电+公共充电）的比例"
    type: ratio
    numerator: swap_order.swap_cnt
    denominator: swap_order.total_energy_cnt
    status: certified
    confidence: 0.99
    sql_template_valid: true
    owner: "energy_dw_team"
    verified_queries:
      - question: "上个月各城市的换电习惯占比排名前5"
        dsl:
          metrics: [swap_habit_ratio]
          dimensions: [city]
          order_by: [{field: swap_habit_ratio, dir: desc}]
          limit: 5

  # 指标 2：跨两张 1:N 物理表的复合比率指标（区分“当期受理”与“订单归属队列”双时间口径）
  - name: swap_complaint_rate
    label: "换电当期受理万单客诉率"
    synonyms: ["换电投诉率", "当期客诉比"]
    description: "统计期内受理的有效客诉工单数与同期换电履约订单数之比（period_occurrence 口径）"
    type: derived_ratio
    additivity: non_additive
    time_alignment:
      mode: period_occurrence                               # 当期受理客诉 / 当期履约订单（注：跨月投诉可能来自上月订单）
      complaint_time_col: swap_complaint.create_dt
      order_time_col: swap_order.dt
    composable_entity: city_period
    immutable: true                                         # 核心 KPI 口径锁死：仅允许公共维度切片，禁止传参改内部过滤或分位算子
    numerator: swap_complaint.valid_complaint_cnt
    denominator: swap_order.swap_cnt
    scale_factor: 10000.0
    status: certified
    confidence: 0.98
    sql_template_valid: true
    owner: "voc_dw_team"

  - name: swap_order_cohort_complaint_rate
    label: "换电履约订单7日归因客诉率"
    synonyms: ["履约订单后续投诉率"]
    description: "统计期内履约的换电订单在随后 7 日观察期内产生的关联客诉比例（cohort 队列口径）"
    type: derived_ratio
    additivity: non_additive
    time_alignment:
      mode: order_cohort                                    # 按订单履约时间对齐，并固定 7 天投诉观察窗口
      cohort_anchor_col: swap_order.dt
      observation_window_days: 7
    composable_entity: order_id
    immutable: true
    numerator: swap_complaint.order_linked_complaint_cnt
    denominator: swap_order.swap_cnt
    scale_factor: 10000.0
    status: certified
    confidence: 0.98
    sql_template_valid: true
    owner: "voc_dw_team"

parameterized_metric_templates:
  # 分析型参数化度量模板（显式声明白名单参数槽 + 强制 DWD 明细或 DWS 分位草图列校验）
  - name: swap_wait_duration_quantile
    label: "换电等待时长分位分布"
    synonyms: ["换电排队中位数", "换电耗时P90"]
    source_model: swap_order_detail
    grain_type: detail                                      # 严禁在无 QuantileState/qdigest 草图的 DWS 汇总表上算跨期分位数
    additivity: non_additive
    raw_col: wait_seconds
    is_parameterized_template: true
    allowed_filter_dims: [city, is_peak_hour]               # 仅授权白名单维度可作参数修饰（不包含未授权的 station_type），防口径私篡
    allowed_quantiles: [0.5, 0.9, 0.95]
    status: certified
    sql_template_valid: true
```

### 2.3 维度字典三级动态映射与物理存储全透明封装

业务方只需说“查一下上海（或简称‘沪’）11 月的换电客诉率”，完全无需关心底层事实表存的是 `city_code INT` 还是 `VARCHAR`、关联哪张维表、按什么字段分区分桶、或是 Hive/Iceberg/Paimon 存储格式。这背后依靠 **“三级字典映射 + Zero-Join 维表消除”** 实现：

| 字典规模层级 | 典型业务维度 | 映射与同步机制 | 运行时行为与编译优化 |
| :--- | :--- | :--- | :--- |
| **Tier 1：低基数静态枚举（`< 20` 值）** | 品牌（`蔚来/乐道 -> nio/alps`）、工单状态、布尔标志 | 直接在 YAML 节点声明 `value_mappings` | 编译期查内存字典，直接替换并下推事实表原生枚举列。 |
| **Tier 2：中高基数维表字典（`20 ~ 100,000` 值）** | **城市（300+ 城 `dim_city_info`）**、省区、全国换电站名 | YAML **绝不硬编码**，仅声明 `lookup_binding`；平台调度完维表后自动同步 `(label, alias) -> code` 进服务内存字典并热更新 ES 自定义词库 | ① 运行时自动把 `上海/上海市/沪` 译为强类型 `310000`；② 内推为事实表裸整型 `city_code = 310000` 激活 Hash Bucket Pruning；③ **纯过滤不分组时实现 `Zero-Join`（整段免除 `LEFT JOIN dim_city_info`）**；未命中时安全回退保留维表 `LEFT JOIN`。 |
| **Tier 3：超高基数实体（`> 100,000` 值）** | 具体门店/长尾车系/千万级商品 SKU | 不塞进内存字典；通过 ES 独立维值索引做在线 Entity Linking 获取精确编码列表，或直接保留维表 `JOIN` 过滤 | 先取高置信 `code` 走分桶 `IN (...)` 下推，防止全表盲扫与内存膨胀。 |

### 2.4 内存语义关系图（In-Memory Semantic DAG）：零图库实现微秒级“走边”

为什么不需要部署任何外部图数据库？
- `[规模估算目标，待生产基准压测校验]`：按全公司沉淀 20,000 个指标与维度节点估算，全部 YAML 解析到服务进程内存中构建有向邻接图（Go 结构体指针图或 Python `networkx`），预计常驻内存约数十 MB，启动加载耗时秒级。
- **多实例版本一致性与失败回滚**：所有无状态编译器实例通过 `semantic_version_id`（Git Commit SHA）与**原子指针双缓冲切换**保持视图一致——仅当全量 YAML 解析、DAG 环检测与关键引用校验全部通过后才原子切换内存引用；若新版本校验失败则原地保持旧版快照并告警回滚，查询响应透传 `semantic_version_id` 便于溯源。
- 当检索定位到 `swap_complaint_rate` 时，内存图在微秒级内自动沿着引用边算出：
  1. 它依赖 `swap_complaint` 和 `swap_order` 两个语义模型；
  2. 求两个模型支持维度的**交集（Common Dimensions）** → 得出该跨表指标合法的公共切片维度为 `[order_date, city]`（而 `brand` 只在订单表有、客诉表没有，因此在内存图层面就能精准判定 `swap_complaint_rate` 不支持按 `brand` 切片！）；
  3. **零双源脑裂**：YAML 只存表名 `dws.dws_power_swap_order_1d`，物理表到底是 Hive、Iceberg 还是 Paimon、最新分区到哪一天、当前用户有没有列权限，全部在编译期实时调平台 **数据地图（唯一物理真值）** 获取，绝不在语义层复制第二份物理元数据。

---

## 第三章：供给侧去折腾化 — 「离线 AST+LLM 提炼工厂」替代「在线切块文档 RAG」

针对“存量几万张表、海量历史 SQL 和零散文档整理起来太折腾”的痛点，核心破局点是：**把对杂乱文档和历史 SQL 的理解，从「每次用户提问时的在线 RAG」前移为「离线自动化提炼成结构化 YAML 的批处理工厂」**。

```mermaid
flowchart LR
    subgraph RawAssets["存量杂乱资产 (不在运行时直接做切块RAG)"]
        QLOG["近90天平台查询日志 & BI报表SQL"]
        DDL["数据地图表/列DDL与健康分"]
        DOC["核心业务口径说明文档 (可选关联)"]
    end

    subgraph Refinery["离线 YAML 提炼工厂 (Offline YAML Refinery)"]
        HOT["Step 1: 二八热度漏斗 (仅取 Top 10%~15% 高频核心表)"]
        AST["Step 2: sqlglot AST 确定性聚类 (抽高频 JOIN ON / GROUP BY / 聚合公式)"]
        SYN["Step 3: LLM 语义合成 (对齐注释与文档生成 candidate YAML)"]
        EXP["Step 4: 编译器自动跑引擎只读 EXPLAIN 静态验真"]
    end

    subgraph ShiftLeft["增量研发与渐进治理"]
        IDE_PR["数仓新建/改表时 IDE Copilot 随表生成 YAML PR"]
        JIT["按线上被问热度推送周度 Top 候选一键转正"]
    end

    subgraph Repo["Git 语义契约仓库"]
        CAND_POOL["candidate 候选池 (带 confidence 分)"]
        CERT_POOL["certified 官方权威池"]
    end

    QLOG --> HOT
    DDL --> HOT
    HOT --> AST
    AST --> SYN
    DOC --> SYN
    SYN --> EXP
    EXP -->|"编译通过"| CAND_POOL
    IDE_PR -->|"架构师合并"| CERT_POOL
    CAND_POOL --> JIT
    JIT -->|"Owner 一键确认"| CERT_POOL
```

### 3.1 四步实现低成本冷启动，绝不烂尾：
1. **二八热度过滤砍掉 85% 无效工作**：统计过去 90 天 Trino/Spark/Doris 查询审计日志与 BI 报表引用频次，只提取承载了 90% 查询流量的 **Top 10%~15% 核心公共表**进入提炼流水线；无人问津的临时表一概忽略。
2. **`sqlglot` AST 确定性抽骨，大模型填肉**：
   - 先用确定性代码（`sqlglot`）解析这些核心表上的成千上万条历史真实 SQL，自动统计出：**表 A 与表 B 98% 的情况下都是用哪两个字段 `JOIN` 的**、**哪些 `SUM(...) / SUM(...)` 表达式反复在多张报表里出现**、**哪些字段最常出现在 `GROUP BY` 里**；
   - 把“确定性 AST 统计骨架 + 表 DDL 列注释 + 关联的核心口径文档”打包喂给大模型，让大模型做它最擅长的归纳命名与补充中文 `description / synonyms`，直接吐出规范的 `status: candidate` YAML 文件。
3. **自动化 `EXPLAIN` 验真与业务准入校验**：必须清醒认识到，计算引擎 `EXPLAIN` **只能验证语法正确性与表/列存在性，无法验证业务口径与 Join 基数是否会扇出**。因此，离线提炼工厂生成的 `candidate` YAML 除通过 `EXPLAIN` 淘汰语法废稿外，还需自动补跑三道准入门禁：
   - **主键唯一性与关联基数抽样探查**：校验所提取 `JOIN ON` 键在维表侧的唯一性（识别多对多膨胀风险）；
   - **历史权威 BI 报表对账**：与原高频报表的历史结算期产出做抽样数值比对（偏差控制在容差内）；
   - **业务 Owner 签字转正**：所有未经人工确认的草稿一律标记 `status: candidate` 与提示徽章，转正为 `certified` 必须经由对应指标 Owner 审核合并。
4. **增量 PR 左移 + 按需渐进转正（Just-in-Time Certification）**：
   - **增量不欠新债**：数仓研发在 Web IDE 上线新 DWS/ADS 表时，Copilot 自动顺带生成 YAML 草稿随同一个 Git PR 评审合入，直接成为 `certified`；
   - **存量不逼全审**：几百上千个离线挖出的 `candidate` 指标无需拉人开会一次性审完——直接放进索引库（带 `status: candidate` 标签），**线上谁被业务高频问到、且被用户点选确认超过 N 次，系统每周自动打包成轻量 PR 推给对应表 Owner 一键点 Merge 转正**，把治理精力 100% 花在刀刃上。

### 3.2 线上运行态闭环：兜底溢出「双门槛去噪 → AST 根因分流 → 自动生成 Git YAML PR」飞轮

冷启动解决历史存量，上线后新需求仍会不断产生第二轨兜底 Text2SQL 查询。为了不把未治理需求长期留在高幻觉区、同时避免给数仓派发大量低质量“垃圾工单”，建立如下四步线上回流闭环：

1. **双门槛去噪采集（拒绝单人重试伪高频与错口径投毒）**：后台只将满足 **“① SQL 物理执行成功 + ② 跨 `>= N` 名独立业务用户重复触发（剔除同一用户报错连试 8 次的伪高频） + ③ 当轮无用户点踩且无人工推翻重写”** 的兜底查询写入溢出审计表。
2. **`sqlglot` AST 骨架归一化聚类**：剥离具体日期与城市字面量，提取出归一化后的表连接、过滤骨架与聚合公式哈希聚类，按周识别 Top 溢出簇。
3. **按溢出根因自动三路分流**：
   - **`ALIAS_GAP`（指标已存在但缺业务黑话）**：自动提取用户原问法中的高频词生成 `synonyms` 补丁 PR；
   - **`QUERY_MODE_GAP`（指标已存在但缺标准分析模式）**：纳入语义编译器外层单层窗口原语模板扩展；
   - **`MODEL_OR_JOIN_GAP`（确实缺新度量、新参数化模板或合法关联边）**：直接送入 3.1 节**离线 AST+LLM 提炼工厂**，自动生成带表血缘/公式并通过计算引擎只读 `EXPLAIN` 验真的 **`candidate YAML` Git PR 草稿**，推送对应域数仓 Owner 一键 Review 合入，彻底替代转化率极低的空白工单。

---

## 第四章：检索、四路消歧与零折腾同步 — 基于 ES 8.x+ 的原子对象混合索引

### 4.1 彻底废除 Chunking：ES 8.x+ 原子对象索引与“富化卡片”设计

我们锁定 **Elasticsearch 8.x+** 作为统一检索底座（绝大多数数据平台的数据地图本来就部署了 ES 集群，可直接复用）。索引设计的铁律是：**绝不切块！每一个 `Metric`、`Tag`、`SemanticModel` 都是 ES 里一条独立完整的 Document，`_id` 直接等于全局唯一标识 `object_fqn`（如 `power_swap.metric.swap_habit_ratio`）。**

#### 1. 核心提效技巧：拼接 150 字“富化对象卡片（Enriched Object Card）”算向量
不要只拿干巴巴的指标名去算 Embedding，而是在写入 ES 前按模板自动拼出一段高信息密度卡片生成 `embedding_vector`（推荐 `BGE-M3` 或 `Qwen3-Embedding`）：
```text
[业务域] 补能换电 | [指标名称] 换电习惯占比 | [别名同义词] 换电比例、换电占加电比重
[口径定义] 统计周期内用户换电次数占公共加电总次数（换电+公共充电）的比例
[计算逻辑] 分子：换电次数求和；分母：换电次数加公共充电次数求和
[支持切片维度] 订单日期、城市、品牌 | [典型问法] 上个月各城市的换电习惯占比排名前5
```

#### 2. ES 8.x+ 索引核心结构与原生 RRF 混合查询配置
- **挂载企业自定义业务分词器（`biz_ik_analyzer`）**：将公司内部专有名词（品牌代号、业务缩写如 `FTT`、`TGI`、`OneID`、业务线黑话）注入自定义词典，防止被切成单字噪音。
- **多字段差异化权重 BM25 + HNSW 向量 + Pre-Filter + 原生 RRF**：
```json
{
  "retriever": {
    "rrf": {
      "retrievers": [
        {
          "standard": {
            "query": {
              "bool": {
                "filter": [{"term": {"sql_template_valid": true}}],
                "must": {
                  "multi_match": {
                    "query": "11月各城市的换电渗透率",
                    "type": "best_fields",
                    "fields": [
                      "label^5",
                      "synonyms^4",
                      "verified_questions^3",
                      "domain^2",
                      "description^1"
                    ]
                  }
                }
              }
            }
          }
        },
        {
          "knn": {
            "field": "enriched_card_vector",
            "query_vector": [0.021, -0.048, "..."],
            "k": 10,
            "num_candidates": 50,
            "filter": {"term": {"sql_template_valid": true}}
          }
        }
      ],
      "rank_window_size": 20,
      "rank_constant": 60
    }
  },
  "size": 8
}
```

### 4.2 真实世界的“一点都不巧”：Top-8 宽召回 + 主 LLM 公式级四路分流

工业界绝不能假设“ES 排第 1 的就一定对”，也无需额外部署维护一个看不懂业务公式的独立小参数 Reranker 模型。最稳健的做法是：**ES 宽召回 Top-8 个完整语义对象摘要卡（带中文分子分母、认证状态与允许维度列表），直接交给主 Agent 大模型对照公式做五种确定性动作分流**：

| 真实线上场景 | 主大模型看到的 Top-8 候选特征 | Agent 强制执行的标准策略动作 |
| :--- | :--- | :--- |
| **1. 唯一精确吻合（且 `certified`）** | 只有 1 个指标的分子分母与用户诉求完全一致，且用户要求的切片维度在该指标 `allowed_dimensions` 白名单内 | **直接填槽**：生成 `Semantic DSL` 调用语义编译器一步出数。 |
| **2. 一词多口径撞车 / 命中 `candidate`** | 例如用户问“换电渗透率”，候选里同时有“按次数算的换电习惯占比”和“按人数算的换电车主活跃占比”；或仅命中未认证的 `candidate` 指标 | **严禁瞎猜，强制反问消歧**：弹出结构化选择卡列出 2~3 个候选的中文分子分母及置信度请用户点选；**用户点选记录自动进入同义词飞轮反哺 `synonyms`**。 |
| **3. 全是沾边假阳性（库内未收录）** | 用户问“换电渗透率”，捞上来的全是“换电站覆盖率”、“换电低分率”，分子分母完全不是一回事 | **主动拒识 + 亮黄牌回退**：判定语义层未覆盖，自动回退数据地图检索底层物理表生成探索性 SQL 草稿，并在回复首行显式标注“未命中官方认证指标，以下为基于物理表临时探查口径”。 |
| **4. 无现成比率，但命中可组合分子+分母双原子** | 库内无现成比率指标，但同时召回已认证的分子 `M1` 与分母 `M2`，且经 **指标可组合性契约校验**（统计主体 `composable_entity`、时间对齐方式 `time_alignment` 与目标人群边界均一致，而非仅凭维度名交集强拼） | **契约校验通过后双原子组合**：在 DSL 中同时请求 `[M1, M2]` 查回基础聚合表，调用确定性计算工具算 `M1 / M2` 并透明披露组合公式；若主体或时间口径冲突，直接拦截并提示反问或转 Track-2 核对。 |
| **5. 指标命中，但请求的维度不支持** | 指标命中了汇总层的 `swap_habit_ratio`，但用户要求按“车身颜色”拆解，不在 `allowed_dimensions` 中 | **白名单前置拦截**：绝不瞎编不存在的列名去报错，直接告知该汇总指标不支持该维度，并提示是否需下钻至 DWD 明细表探索。 |

### 4.3 零折腾双路增量更新与物理 DDL 变更秒级熔断

因为彻底取消了文本切块，所有更新都变成了**按主键 `object_fqn` 的键值级原子操作**，同时引入 **版本快照、依赖级联传播与失败原子回滚** 机制（避免仅比较单对象 `content_sha256` 漏掉上游模型/维表变更的间接影响；计算哈希时纳入 DAG 上游传递依赖闭包指纹 `transitive_dep_hash`，并在 ES 按 `semantic_version_id` 别名原子发布，失败则秒级回切）：

```mermaid
sequenceDiagram
    autonumber
    participant Git as "Git 语义仓库 (YAML PR)"
    participant Sync as "语义同步与巡检服务"
    participant ES as "ES 8.x+ (semantic_objects)"
    participant DM as "数据地图 (table changes 事件流)"
    participant Eng as "计算引擎 (只读 EXPLAIN)"

    rect rgb(235, 245, 255)
        Note over Git,ES: "链路 A：YAML 新增 / 修改 / 删除 (按 SHA256 差量秒级同步)"
        Git->>Sync: "PR Merge Webhook 推送变更文件列表"
        Sync->>Sync: "解析原子对象并计算 content_sha256，仅筛出哈希变化的 1~N 个对象"
        Sync->>Sync: "仅对变化对象重算 150字富化卡片 Embedding，刷新内存语义图"
        Sync->>ES: "PUT /semantic_objects/_doc/{object_fqn} 幂等覆盖 (删对象则 DELETE)"
    end

    rect rgb(255, 243, 235)
        Note over DM,Eng: "链路 B：上游物理表删列 / 改类型 (免重算向量，秒级自动熔断)"
        DM->>Sync: "推送 DDL 变更事件 (如 dws_power_swap_order_1d 字段改名)"
        Sync->>Sync: "查内存反向索引表 -> 秒级找出关联的 3 个 Metric 对象"
        Sync->>Eng: "调用语义编译器生成测试 SQL 并发起只读 EXPLAIN"
        Eng-->>Sync: "返回 Column not found 编译异常"
        Sync->>ES: "POST _update/{object_fqn} 原地置 sql_template_valid = false"
        Sync-->>Git: "自动生成 YAML 修复建议 Diff PR 并通知指标 Owner"
    end
```

---

## 第五章：最后一公里确定性 — 基于 `sqlglot` AST 的多方言语义编译器与服务化协议

### 5.1 严格划清权责：`Semantic DSL` vs `Executable SQL`

- **大模型只输出 `Semantic DSL`（JSON 选词填空）**：零表名、零 `JOIN`、零聚合公式、零分区语法，把大模型出错率压到接近 0%；
- **后端编译器输出 `Executable SQL`（100% 确定性代码生成）**：基于开源多方言 SQL AST 库 **`sqlglot`** 构建轻量模块化编译器（核心代码仅数千行，无重型外部 BI 框架绑定）。

### 5.2 基于 `sqlglot` 的五步确定性编译流水线（根治扇出与比率误算）

当编译器收到一段跨表指标请求 DSL：
```json
{
  "workspace": "ad_data",
  "engine": "trino",
  "metrics": ["swap_complaint_rate", "swap_habit_ratio"],
  "dimensions": ["city"],
  "time_range": {"start": "2026-11-01", "end": "2026-11-30"},
  "order_by": [{"field": "swap_complaint_rate", "dir": "desc"}],
  "limit": 10
}
```

后端 `sqlglot` 编译器依次执行 **5 个确定性 Pass**：

1. **Pass 1（语义图可达性与权限预检）**：校验 `swap_complaint_rate` 和 `swap_habit_ratio` 是否均支持 `city` 与时间维度；调数据地图接口确认当前用户在 `ad_data` 空间下对 `dws_power_swap_order_1d`、`dwd_power_swap_complaint_di`、`dim_city_info` 拥有读取权限。
2. **Pass 2（动态字典解析 + 三级物理存储裁剪下推：Partition + Hash Bucket + Sort Key 保护）**：
   - 实时查询事实表在数据地图中的 `storage_engine`（Hive / Iceberg / Paimon / Doris / StarRocks）、`physical_hints` 分区/分桶/排序元数据；
   - **维表字典实时翻译与双下推**：通过 `DimensionLookupResolver` 根据 `lookup_binding` 定期从 `dim.dim_city_info` 同步的双向映射，将业务侧传入的 `上海 / 上海市 / 沪` 或 `IN` 列表自动译为强类型编码 `310000`；对照物理列类型保持等号左侧为**裸列（严禁套 `CAST / LOWER / COALESCE` 函数破坏 Hash 桶号计算）**并直接内推至所有事实表 CTE 的 `WHERE` 内部，在物理表按该键完成分区/分桶部署的前提下，配合上线前的 `EXPLAIN` 与运行时统计校验保障 **分区裁剪 → 分桶/Tablet 裁剪 → ZoneMap 跳块** 与 **Colocate Join** 生效。
3. **Pass 3（前置强校验 + 按语义模型粒度拆分独立预聚合 CTE + `Zero-Join` 维表裁剪）**：
   - **前置强校验防静默丢弃**：编译前统一校验所有分组与过滤维度是否被全部涉及事实表支持、操作符是否在允许集合内；若任一表不支持即刻报错拒绝，严禁部分表过滤、部分表静默跳过；
   - **拆 CTE 防扇出 + `Zero-Join`**：绝不把订单表和客诉表直接 `JOIN` 后 `SUM`；为每个 `semantic_model` 生成独立预聚合 CTE，并通过两级裁剪跳过未引用维表，纯过滤不分组且命中字典下推时消除 `LEFT JOIN`（`Zero-Join`）。
4. **Pass 4（公共维度骨架 `cte_dim_spine` 对齐与比率安全相除）**：
   - 对 2 张及以上事实表且带分组维度时，先构建各 CTE 维度列的 `UNION` 去重骨架 **`cte_dim_spine`**，再依次 `LEFT JOIN` 各事实表 CTE（**彻底解决 3 张及以上事实表均与首表做 `FULL JOIN` 时首表缺失维度导致拆行重复的 Bug**，同时规避 MPP 引擎限制）；纯过滤无分组时走 `CROSS JOIN` 合并标量 CTE；比率严格执行 `SUM_A * scale / NULLIF(SUM_B, 0)`。
5. **Pass 5（受控 AST 子集多方言转译与领域插件扩展）**：
   - 调用 `sqlglot` 对受控 AST 子集做多方言转译（注：`sqlglot` 官方对部分冷门语法采用尽力转换策略，因此我们限定于已验证的白名单 AST 节点并在 **Trino / Spark / Doris / StarRocks / DuckDB** 上逐一做双向解析校验）；
   - **插件化扩展钩子**：支持挂载画像 `RoaringBitmap` 集合运算与各引擎独立的 `window_funnel` 方言适配器。

#### 核心多表拆 CTE + 动态字典解析 + `Zero-Join` 维表裁剪 + 裸分桶键内推的 Python `sqlglot` 实现：
```python
from typing import Any
import sqlglot


def _format_typed_literal(val: Any, col_type: str = "VARCHAR") -> str:
    if col_type.upper() in {"INT", "BIGINT", "INTEGER"}:
        return str(int(val))
    return "'" + str(val).replace("'", "''") + "'"


class DimensionLookupResolver:
    """按 YAML lookup_binding 从维表定时同步 (标准名/简称) -> 物理编码的动态映射，杜绝手写静态全量字典"""

    def __init__(self) -> None:
        self._dim_maps: dict[str, dict[str, Any]] = {}
        self._dim_types: dict[str, str] = {}
        self._dim_strip_suffixes: dict[str, tuple[str, ...]] = {}

    def sync_from_db(self, conn: Any, dim_name: str, binding_cfg: dict[str, Any]) -> int:
        cols = [binding_cfg["key_col"], binding_cfg["label_col"], *binding_cfg.get("alias_cols", [])]
        strip_suffixes = tuple(binding_cfg.get("strip_suffixes", []))
        rows = conn.execute(f"SELECT {', '.join(cols)} FROM {binding_cfg['dim_table']}").fetchall()
        mapping: dict[str, Any] = {}
        for row in rows:
            code_val = row[0]
            for txt in row[1:]:
                if txt is not None:
                    norm = str(txt).strip()
                    mapping[norm] = code_val
                    for suf in strip_suffixes:
                        if norm.endswith(suf) and len(norm) > len(suf):
                            mapping[norm[:-len(suf)]] = code_val
        self._dim_maps[dim_name] = mapping
        self._dim_types[dim_name] = binding_cfg.get("key_type", "VARCHAR")
        self._dim_strip_suffixes[dim_name] = strip_suffixes
        return len(mapping)

    def resolve_values(self, dim_name: str, raw_val_or_list: Any) -> tuple[list[Any], str] | None:
        mapping = self._dim_maps.get(dim_name)
        if not mapping:
            return None
        strip_suffixes = self._dim_strip_suffixes.get(dim_name, ())
        items = raw_val_or_list if isinstance(raw_val_or_list, (list, tuple)) else [raw_val_or_list]
        resolved = []
        for item in items:
            norm = str(item).strip()
            if norm in mapping:
                resolved.append(mapping[norm])
            else:
                matched = False
                for suf in strip_suffixes:
                    if norm.endswith(suf) and norm[:-len(suf)] in mapping:
                        resolved.append(mapping[norm[:-len(suf)]])
                        matched = True
                        break
                if not matched:
                    return None
        return resolved, self._dim_types[dim_name]


def normalize_semantic_dsl(raw_dsl: dict[str, Any]) -> dict[str, Any]:
    """统一外部 JSON Semantic DSL (dimensions / time_range / order_by list) 与内部编译契约"""
    norm = dict(raw_dsl)
    if "group_by_dims" not in norm:
        norm["group_by_dims"] = list(raw_dsl.get("dimensions", []))
    if "time_range" in raw_dsl and ("start_date" not in norm or "end_date" not in norm):
        tr = raw_dsl["time_range"]
        norm["start_date"] = tr["start"]
        norm["end_date"] = tr["end"]
    order_raw = norm.get("order_by")
    if isinstance(order_raw, list):
        norm["order_by"] = ", ".join(
            f"{item['field']} {item.get('dir', 'ASC').upper()}" for item in order_raw
        )
    return norm


def compile_multi_table_metric_sql(
    models: dict,
    metric_spec: dict,
    dsl: dict,
    lookup_resolver: DimensionLookupResolver | None = None,
    dialect: str = "trino",
) -> str:
    dsl = normalize_semantic_dsl(dsl)
    dims = dsl["group_by_dims"]
    filters = dsl.get("filters", [])

    # Pre-flight 统一契约校验：严禁某张事实表不支持维度或操作符时静默丢弃过滤条件
    for flt in filters:
        f_dim, f_op = flt["dim"], flt.get("op", "=").lower()
        if f_op not in {"=", "in"}:
            raise ValueError(f"过滤契约拦截：不支持的操作符 '{f_op}'（仅支持 '=' 与 'in'），拒绝静默跳过")
        for model_name, bp in models.items():
            if f_dim not in bp["dims"]:
                raise ValueError(f"过滤契约拦截：模型 '{model_name}' 不支持过滤维度 '{f_dim}'，拒绝部分表静默失效")
    for d in dims:
        for model_name, bp in models.items():
            if d not in bp["dims"]:
                raise ValueError(f"维度契约拦截：模型 '{model_name}' 不支持分组维度 '{d}'")

    cte_names, cte_queries = [], {}

    # 1. 遍历涉及的每张 1:N 事实表，各自建独立预聚合 CTE（防直连行数相乘膨胀）
    for model_name, bp in models.items():
        cte_alias = f"cte_{model_name}"
        cte_names.append(cte_alias)
        sub_q = sqlglot.select().from_(f"{bp['table']} AS {model_name}")

        # 仅当维度被 GROUP BY/SELECT 引用时才先记入 needed_joins（filter-only 先尝试 Zero-Join 内推）
        needed_joins = {bp["dims"][d][0] for d in dims if bp["dims"][d][0]}
        lookup_bindings = bp.get("lookup_bindings", {})
        pushdown_map = bp.get("bucket_pushdown", {})
        extra_wheres = []

        for flt in filters:
            f_dim, f_op, f_val = flt["dim"], flt.get("op", "=").lower(), flt["val"]
            pushed = False

            # Tier 2: 动态维表字典解析 -> 内推事实表裸外键/分桶列 (= 或 IN)，命中即免除维表 JOIN！
            if f_dim in lookup_bindings and lookup_resolver is not None and f_op in {"=", "in"}:
                b_cfg = lookup_bindings[f_dim]
                resolved_res = lookup_resolver.resolve_values(f_dim, f_val)
                if resolved_res is not None:
                    codes, k_type = resolved_res
                    fk_col = f"{model_name}.{b_cfg['fact_foreign_key']}"
                    if f_op == "=" and len(codes) == 1:
                        extra_wheres.append(f"{fk_col} = {_format_typed_literal(codes[0], k_type)}")
                    else:
                        lits = ", ".join(_format_typed_literal(c, k_type) for c in codes)
                        extra_wheres.append(f"{fk_col} IN ({lits})")
                    pushed = True

            # Tier 1: 低基数静态枚举字典下推
            if not pushed and f_dim in pushdown_map and f_op == "=" and f_val in pushdown_map[f_dim]["mapping"]:
                b_info = pushdown_map[f_dim]
                lit = _format_typed_literal(b_info["mapping"][f_val], b_info["type"])
                extra_wheres.append(f"{model_name}.{b_info['bucket_col']} = {lit}")
                pushed = True

            # 安全回退：仅当未命中字典（如模糊词/未知别名）才挂载对应维表 JOIN 过滤
            if not pushed:
                j_alias, col_sql = bp["dims"][f_dim]
                if j_alias:
                    needed_joins.add(j_alias)
                if f_op == "=":
                    extra_wheres.append(f"{col_sql} = {_format_typed_literal(f_val)}")
                elif f_op == "in":
                    lits = ", ".join(_format_typed_literal(v) for v in f_val)
                    extra_wheres.append(f"{col_sql} IN ({lits})")

        for j_alias in sorted(needed_joins):
            j_cfg = bp["joins"][j_alias]
            sub_q = sub_q.join(f"{j_cfg['table']} AS {j_alias}", on=j_cfg["on"], join_type="LEFT")

        for d in dims:
            _, col_sql = bp["dims"][d]
            sub_q = sub_q.select(f"{col_sql} AS {d}").group_by(col_sql)
        for m_alias, m_expr in bp["measures"].items():
            sub_q = sub_q.select(f"{m_expr} AS {m_alias}")

        part_col = bp.get("physical_hints", {}).get("partition_col") or bp["partition_col"]
        p_col = f"{model_name}.{part_col}"
        sub_q = sub_q.where(f"{p_col} >= '{dsl['start_date']}' AND {p_col} <= '{dsl['end_date']}'")
        for w in extra_wheres:
            sub_q = sub_q.where(w)
        cte_queries[cte_alias] = sub_q

    # 2. 外层主查询挂载单粒度 CTE（>=2张表带分组走 cte_dim_spine + LEFT JOIN 防拆行；纯过滤无分组走 CROSS JOIN）
    first_cte = cte_names[0]
    if len(cte_names) == 1:
        outer_q = sqlglot.select().from_(first_cte).with_(first_cte, as_=cte_queries[first_cte])
        for d in dims:
            outer_q = outer_q.select(f"{first_cte}.{d} AS {d}")
    elif dims:
        spine_q = sqlglot.select(*dims).from_(first_cte)
        for other_cte in cte_names[1:]:
            spine_q = spine_q.union(sqlglot.select(*dims).from_(other_cte), distinct=True)
        outer_q = sqlglot.select().from_("cte_dim_spine")
        for cte_alias, sub_q in cte_queries.items():
            outer_q = outer_q.with_(cte_alias, as_=sub_q)
        outer_q = outer_q.with_("cte_dim_spine", as_=spine_q)
        for cte_alias in cte_names:
            join_cond = " AND ".join(f"cte_dim_spine.{d} = {cte_alias}.{d}" for d in dims)
            outer_q = outer_q.join(cte_alias, on=join_cond, join_type="LEFT")
        for d in dims:
            outer_q = outer_q.select(f"cte_dim_spine.{d} AS {d}")
    else:
        outer_q = sqlglot.select().from_(first_cte)
        for cte_alias, sub_q in cte_queries.items():
            outer_q = outer_q.with_(cte_alias, as_=sub_q)
        for other_cte in cte_names[1:]:
            outer_q = outer_q.join(other_cte, join_type="CROSS")

    for m_out in metric_spec["select_metrics"]:
        outer_q = outer_q.select(f"{m_out['expr']} AS {m_out['name']}")

    if dsl.get("order_by"):
        outer_q = outer_q.order_by(dsl["order_by"])
    if dsl.get("limit"):
        outer_q = outer_q.limit(dsl["limit"])
    return outer_q.sql(dialect=dialect, pretty=True)
```

#### 编译产物 SQL 对比（纯过滤 `city = '沪'` 时自动触发 `Zero-Join` 消除维表关联）：
```sql
-- 场景：业务只问“沪（上海）11月换电万单客诉率与习惯占比是多少”，不按城市分组！
-- 编译器通过 lookup_binding 解析 '沪' -> 310000，自动屏蔽 dt/create_dt 差异并 100% 省略 LEFT JOIN dim.dim_city_info：
WITH cte_swap_order AS (
  SELECT
    SUM(swap_order.swap_order_cnt) AS m_swap_cnt,
    SUM(swap_order.swap_order_cnt + swap_order.public_charge_cnt) AS m_total_energy_cnt
  FROM dws.dws_power_swap_order_1d AS swap_order
  WHERE (swap_order.dt >= '2026-11-01' AND swap_order.dt <= '2026-11-30')
    AND swap_order.city_code = 310000
), cte_swap_complaint AS (
  SELECT
    COUNT(DISTINCT CASE WHEN swap_complaint.is_valid = 1 THEN swap_complaint.complaint_id END) AS m_valid_complaint_cnt
  FROM dwd.dwd_power_swap_complaint_di AS swap_complaint
  WHERE (swap_complaint.create_dt >= '2026-11-01' AND swap_complaint.create_dt <= '2026-11-30')
    AND swap_complaint.city_code = 310000
)
SELECT
  CAST(COALESCE(cte_swap_complaint.m_valid_complaint_cnt, 0) * 10000.0 AS DOUBLE) / NULLIF(cte_swap_order.m_swap_cnt, 0) AS swap_complaint_rate,
  CAST(cte_swap_order.m_swap_cnt * 1.0 AS DOUBLE) / NULLIF(cte_swap_order.m_total_energy_cnt, 0) AS swap_habit_ratio
FROM cte_swap_order
CROSS JOIN cte_swap_complaint;
```

而当用户明确需要**按城市分组排行榜**（`dimensions: [city]`）时，编译器自动补充 `LEFT JOIN dim.dim_city_info` 翻译各城市中文名，并用 **公共维度骨架 `cte_dim_spine` + `LEFT JOIN`** 对齐合并（兼容 2 张及 3 张以上事实表且不拆行）：
```sql
WITH cte_swap_order AS (
  SELECT
    city_dim.city_std_name AS city,
    SUM(swap_order.swap_order_cnt) AS m_swap_cnt,
    SUM(swap_order.swap_order_cnt + swap_order.public_charge_cnt) AS m_total_energy_cnt
  FROM dws.dws_power_swap_order_1d AS swap_order
  LEFT JOIN dim.dim_city_info AS city_dim
    ON swap_order.city_code = city_dim.city_code
  WHERE swap_order.dt >= '2026-11-01' AND swap_order.dt <= '2026-11-30'
  GROUP BY city_dim.city_std_name
),
cte_swap_complaint AS (
  SELECT
    city_dim.city_std_name AS city,
    COUNT(DISTINCT CASE WHEN swap_complaint.is_valid = 1 THEN swap_complaint.complaint_id END) AS m_valid_complaint_cnt
  FROM dwd.dwd_power_swap_complaint_di AS swap_complaint
  LEFT JOIN dim.dim_city_info AS city_dim
    ON swap_complaint.city_code = city_dim.city_code
  WHERE swap_complaint.create_dt >= '2026-11-01' AND swap_complaint.create_dt <= '2026-11-30'
  GROUP BY city_dim.city_std_name
),
cte_dim_spine AS (
  SELECT city FROM cte_swap_order
  UNION
  SELECT city FROM cte_swap_complaint
)
SELECT
  cte_dim_spine.city AS city,
  COALESCE(cte_swap_complaint.m_valid_complaint_cnt, 0) * 10000.0 / NULLIF(cte_swap_order.m_swap_cnt, 0) AS swap_complaint_rate,
  cte_swap_order.m_swap_cnt * 1.0 / NULLIF(cte_swap_order.m_total_energy_cnt, 0) AS swap_habit_ratio
FROM cte_dim_spine
LEFT JOIN cte_swap_order
  ON cte_dim_spine.city = cte_swap_order.city
LEFT JOIN cte_swap_complaint
  ON cte_dim_spine.city = cte_swap_complaint.city
ORDER BY swap_complaint_rate DESC NULLS LAST
LIMIT 10
```

### 5.3 编译器演进上限（四大扩展算子完整 Python `sqlglot` 实现）与双轨制架构

基础版“拆 CTE + 维表裁剪”约覆盖日常 65%~75% 的指标查询。平台化演进时，可在 `sqlglot` AST 上叠加 **四大模块化算子插件**，将确定性编译覆盖率推高至 **90% 左右**。以下是四大升级算子与第二轨 AST 安检员的完整 Python `sqlglot` 模块化实现：

#### 1. 扩展算子一：同环比时间偏移算子（Period-over-Period CTE）
> **关键细节**：在 Python 层预先算出偏移后的字面量起止日期再塞进 `cte_prev` 的 `WHERE`，确保分区列与分桶列保持**干净裸列**，绝不在 SQL 列上套 `DATE_ADD(dt, -1)` 导致分区裁剪失效。

```python
import calendar
from datetime import date, timedelta
import sqlglot


def _shift_calendar_months(dt_str: str, months: int, align_month_end: bool = False) -> str:
    """精确自然月日历偏移（处理大小月月末对齐与闰年 2 月 29 日）"""
    d = date.fromisoformat(dt_str)
    total_months = d.year * 12 + (d.month - 1) - months
    y, m_idx = divmod(total_months, 12)
    m = m_idx + 1
    last_day = calendar.monthrange(y, m)[1]
    is_src_end = d.day == calendar.monthrange(d.year, d.month)[1]
    target_day = last_day if (align_month_end and is_src_end) else min(d.day, last_day)
    return date(y, m, target_day).isoformat()


def compile_period_over_period_sql(
    table: str, part_col: str, dim_col: str, measure_sql: str,
    curr_start: str, curr_end: str, shift_days: int = 30,
    shift_mode: str = "days", shift_months: int = 1, dialect: str = "trino"
) -> str:
    # Python 侧预计算对比期字面量日期（支持 calendar_month 自然月与 days 双模式），保护裸分区裁剪
    if shift_mode == "calendar_month":
        prev_s = _shift_calendar_months(curr_start, shift_months, align_month_end=False)
        prev_e = _shift_calendar_months(curr_end, shift_months, align_month_end=True)
    else:
        prev_s = (date.fromisoformat(curr_start) - timedelta(days=shift_days)).isoformat()
        prev_e = (date.fromisoformat(curr_end) - timedelta(days=shift_days)).isoformat()

    def _build_period_cte(s_dt: str, e_dt: str) -> sqlglot.exp.Select:
        return (
            sqlglot.select(f"{dim_col} AS dim_key", f"{measure_sql} AS metric_val")
            .from_(table)
            .where(f"{part_col} >= '{s_dt}' AND {part_col} <= '{e_dt}'")
            .group_by(dim_col)
        )

    outer = (
        sqlglot.select(
            "COALESCE(cte_curr.dim_key, cte_prev.dim_key) AS dim_key",
            "COALESCE(cte_curr.metric_val, 0) AS curr_val",
            "COALESCE(cte_prev.metric_val, 0) AS prev_val",
            # 注意: 当期跌零无行时必须 COALESCE(curr, 0) 才能准确算出 -100% 而非吞成 NULL
            "(COALESCE(cte_curr.metric_val, 0) - cte_prev.metric_val) * 1.0 "
            "/ NULLIF(cte_prev.metric_val, 0) AS pop_growth_rate",
        )
        .from_("cte_curr")
        .with_("cte_curr", as_=_build_period_cte(curr_start, curr_end))
        .with_("cte_prev", as_=_build_period_cte(prev_s, prev_e))
        .join("cte_prev", on="cte_curr.dim_key = cte_prev.dim_key", join_type="FULL")
    )
    return outer.sql(dialect=dialect, pretty=True)
```

#### 2. 扩展算子二：半可加期末快照与滑动窗口算子（Semi-Additive & Rolling Window）
> **适用场景**：账户余额、在库电池包库存等在时间维不可直接相加的指标（先用 `ROW_NUMBER() = 1` 取窗口期末最新快照，再在城市等可加维度做 `SUM`），以及近 7 日滑动均值。

```python
def compile_semi_additive_snapshot_sql(
    table: str,
    entity_col: str,
    part_col: str,
    group_dims: list[str],
    measure_col: str,
    start_dt: str,
    end_dt: str,
    agg_op: str = "SUM",
    alias: str = "period_end_val",
    dialect: str = "trino",
) -> str:
    """通用半可加期末快照算子：按实体提取区间最新一条快照，再按 group_dims 做跨实体聚合（支持 0 维/多维）"""
    inner_cols = list(dict.fromkeys([entity_col, *group_dims, part_col, measure_col]))
    cte_latest_snap = (
        sqlglot.select(
            *inner_cols,
            f"ROW_NUMBER() OVER (PARTITION BY {entity_col} ORDER BY {part_col} DESC) AS rn",
        )
        .from_(table)
        .where(f"{part_col} >= '{start_dt}' AND {part_col} <= '{end_dt}'")
    )

    agg_expr = f"{agg_op.upper()}({measure_col}) AS {alias}"
    outer = (
        sqlglot.select(*group_dims, agg_expr)
        .from_("cte_snap")
        .with_("cte_snap", as_=cte_latest_snap)
        .where("rn = 1")
    )
    if group_dims:
        outer = outer.group_by(*group_dims).order_by(*group_dims)
    return outer.sql(dialect=dialect, pretty=True)


def compile_rolling_window_sql(
    table: str,
    group_dims: list[str],
    dt_col: str,
    measure_col: str,
    start_dt: str,
    end_dt: str,
    window_days: int = 7,
    agg_op: str = "AVG",
    missing_fill: str = "zero",
    alias: str = "rolling_val",
    dialect: str = "trino",
) -> str:
    """通用连续日期补齐滑动窗口算子：先构造 cte_date_spine 补齐断档日期（防 N 行跨越十几天），再算 N 日滚动窗口"""
    if window_days < 1:
        raise ValueError("window_days must be >= 1")
    d_cur, d_end = date.fromisoformat(start_dt), date.fromisoformat(end_dt)
    all_dates = []
    while d_cur <= d_end:
        all_dates.append(d_cur.isoformat())
        d_cur += timedelta(days=1)

    date_spine_q = sqlglot.select(f"'{all_dates[0]}' AS {dt_col}")
    for d_str in all_dates[1:]:
        date_spine_q = date_spine_q.union(sqlglot.select(f"'{d_str}' AS {dt_col}"), distinct=False)

    val_expr = "COALESCE(cte_daily.daily_val, 0)" if missing_fill == "zero" else "cte_daily.daily_val"
    preceding = window_days - 1
    op = agg_op.upper()

    if group_dims:
        cte_dim_entities = (
            sqlglot.select(*group_dims)
            .distinct()
            .from_(table)
            .where(f"{dt_col} >= '{start_dt}' AND {dt_col} <= '{end_dt}'")
        )
        cte_daily = (
            sqlglot.select(*group_dims, dt_col, f"SUM({measure_col}) AS daily_val")
            .from_(table)
            .where(f"{dt_col} >= '{start_dt}' AND {dt_col} <= '{end_dt}'")
            .group_by(*group_dims, dt_col)
        )
        dim_selects = [f"cte_dim_entities.{d} AS {d}" for d in group_dims]
        join_cond = " AND ".join(f"cte_dim_entities.{d} = cte_daily.{d}" for d in group_dims)
        cte_filled = (
            sqlglot.select(*dim_selects, f"cte_date_spine.{dt_col} AS {dt_col}", f"{val_expr} AS daily_val")
            .from_("cte_dim_entities")
            .join("cte_date_spine", join_type="CROSS")
            .join("cte_daily", on=f"{join_cond} AND cte_date_spine.{dt_col} = cte_daily.{dt_col}", join_type="LEFT")
        )
        part_clause = f"PARTITION BY {', '.join(group_dims)} "
        rolling_expr = f"{op}(daily_val) OVER ({part_clause}ORDER BY {dt_col} ROWS BETWEEN {preceding} PRECEDING AND CURRENT ROW) AS {alias}"
        outer = (
            sqlglot.select(*group_dims, dt_col, "daily_val", rolling_expr)
            .from_("cte_filled")
            .with_("cte_date_spine", as_=date_spine_q)
            .with_("cte_dim_entities", as_=cte_dim_entities)
            .with_("cte_daily", as_=cte_daily)
            .with_("cte_filled", as_=cte_filled)
            .order_by(*(f"{d} ASC" for d in group_dims), f"{dt_col} ASC")
        )
    else:
        cte_daily = (
            sqlglot.select(dt_col, f"SUM({measure_col}) AS daily_val")
            .from_(table)
            .where(f"{dt_col} >= '{start_dt}' AND {dt_col} <= '{end_dt}'")
            .group_by(dt_col)
        )
        cte_filled = (
            sqlglot.select(f"cte_date_spine.{dt_col} AS {dt_col}", f"{val_expr} AS daily_val")
            .from_("cte_date_spine")
            .join("cte_daily", on=f"cte_date_spine.{dt_col} = cte_daily.{dt_col}", join_type="LEFT")
        )
        rolling_expr = f"{op}(daily_val) OVER (ORDER BY {dt_col} ROWS BETWEEN {preceding} PRECEDING AND CURRENT ROW) AS {alias}"
        outer = (
            sqlglot.select(dt_col, "daily_val", rolling_expr)
            .from_("cte_filled")
            .with_("cte_date_spine", as_=date_spine_q)
            .with_("cte_daily", as_=cte_daily)
            .with_("cte_filled", as_=cte_filled)
            .order_by(f"{dt_col} ASC")
        )
    return outer.sql(dialect=dialect, pretty=True)
```

#### 3. 扩展算子三：多引擎自适应有序转化漏斗算子（Doris/StarRocks `window_funnel` vs Trino 标准链）
> **工程价值**：同一份 JSON 漏斗 DSL，面向 Doris / StarRocks 自动编译为 C++ 向量化原生函数 `window_funnel(...)` 极速执行；面向 Trino / Spark 自动降级编译为标准有序时间聚合 CTE。

```python
def compile_funnel_sql(
    event_table: str, entity_col: str, ts_col: str, ev_col: str, part_col: str,
    steps: list[str], window_sec: int, start_dt: str, end_dt: str, dialect: str = "doris"
) -> str:
    step_list_sql = ", ".join(f"'{s}'" for s in steps)

    if dialect in {"doris", "starrocks"}:
        # Doris 与 StarRocks window_funnel 参数签名与事件数组传参不同，独立适配
        conds = ", ".join(f"{ev_col} = '{s}'" for s in steps)
        wf_expr = (
            f"window_funnel({window_sec}, 'default', {ts_col}, {conds}) AS max_reached_step"
            if dialect == "doris"
            else f"window_funnel({window_sec}, {ts_col}, 0, [{conds}]) AS max_reached_step"
        )
        cte_entity = (
            sqlglot.select(
                entity_col,
                wf_expr,
            )
            .from_(event_table)
            .where(f"{part_col} >= '{start_dt}' AND {part_col} <= '{end_dt}'")
            .where(f"{ev_col} IN ({step_list_sql})")
            .group_by(entity_col)
        )
        agg_selects = [
            f"COUNT(CASE WHEN max_reached_step >= {idx} THEN 1 END) AS step_{idx}_entities"
            for idx in range(1, len(steps) + 1)
        ]
        return (
            sqlglot.select(*agg_selects)
            .from_("cte_funnel")
            .with_("cte_funnel", as_=cte_entity)
            .sql(dialect=dialect, pretty=True)
        )

    # Trino / Spark / ANSI 精确回退：支持任意 N 步且兼容“同一实体第1次尝试未转化、后续尝试成功转化”场景
    base_events = (
        sqlglot.select(entity_col, ts_col, ev_col)
        .from_(event_table)
        .where(f"{part_col} >= '{start_dt}' AND {part_col} <= '{end_dt}'")
        .where(f"{ev_col} IN ({step_list_sql})")
    )
    chain_q = (
        sqlglot.select(f"e0.{entity_col} AS {entity_col}")
        .from_("cte_events AS e0")
        .where(f"e0.{ev_col} = '{steps[0]}'")
    )
    for idx in range(1, len(steps)):
        prev_a, curr_a = f"e{idx - 1}", f"e{idx}"
        on_clause = (
            f"{curr_a}.{entity_col} = e0.{entity_col} AND {curr_a}.{ev_col} = '{steps[idx]}' "
            f"AND {curr_a}.{ts_col} > {prev_a}.{ts_col} "
            f"AND {curr_a}.{ts_col} <= e0.{ts_col} + INTERVAL '{window_sec}' SECOND"
        )
        chain_q = chain_q.join(f"cte_events AS {curr_a}", on=on_clause, join_type="LEFT")

    max_cases = [
        "WHEN " + " AND ".join(f"e{i}.{ts_col} IS NOT NULL" for i in range(1, k)) + f" THEN {k}"
        for k in range(len(steps), 1, -1)
    ]
    chain_q = chain_q.select("MAX(CASE " + " ".join(max_cases) + " ELSE 1 END) AS max_reached_step").group_by(f"e0.{entity_col}")
    agg_selects = [
        f"COUNT(CASE WHEN max_reached_step >= {idx} THEN 1 END) AS step_{idx}_entities"
        for idx in range(1, len(steps) + 1)
    ]
    return (
        sqlglot.select(*agg_selects)
        .from_("cte_funnel")
        .with_("cte_events", as_=base_events)
        .with_("cte_funnel", as_=chain_q)
        .sql(dialect=dialect, pretty=True)
    )
```

#### 4. 扩展算子四：二次嵌套个体分档聚合算子（Two-Stage Cohort Bucketing）
> **适用场景**：“先按 `one_id` 算出每人当月换电次数，再按 `1次 / 2-5次 / 5次以上` 分档统计各城市各档人数与占比”。

```python
def compile_two_stage_tier_sql(
    table: str,
    entity_col: str,
    group_dims: list[str],
    measure_expr: str,
    part_col: str,
    start_dt: str,
    end_dt: str,
    tier_buckets: list[tuple[str, str]],
    default_tier: str,
    tier_col: str = "metric_tier",
    dialect: str = "trino",
) -> str:
    """通用二阶段实体分档聚合算子：先按 entity_col 一阶聚合，再按声明式 tier_buckets 分档统计各组实体数与占比"""
    cte_entity = (
        sqlglot.select(entity_col, *group_dims, f"{measure_expr} AS entity_metric_val")
        .from_(table)
        .where(f"{part_col} >= '{start_dt}' AND {part_col} <= '{end_dt}'")
        .group_by(entity_col, *group_dims)
    )
    when_clauses = " ".join(
        f"WHEN entity_metric_val {cond_sql} THEN '{label}'" for label, cond_sql in tier_buckets
    )
    tier_case = f"CASE {when_clauses} ELSE '{default_tier}' END"
    part_clause = f"PARTITION BY {', '.join(group_dims)}" if group_dims else ""
    outer = (
        sqlglot.select(
            *group_dims,
            f"{tier_case} AS {tier_col}",
            "COUNT(1) AS entity_cnt",
            f"COUNT(1) * 1.0 / NULLIF(SUM(COUNT(1)) OVER ({part_clause}), 0) AS tier_ratio",
        )
        .from_("cte_entity")
        .with_("cte_entity", as_=cte_entity)
        .group_by(*group_dims, tier_case)
    )
    if group_dims:
        outer = outer.order_by(*(f"{d} ASC" for d in group_dims), f"{tier_col} ASC")
    else:
        outer = outer.order_by(f"{tier_col} ASC")
    return outer.sql(dialect=dialect, pretty=True)
```

#### 5. 扩展算子五：核心 KPI 锁死与白名单受控参数化分位数算子（`Percentile / Quantile` + 粒度防错）
> **架构取舍**：绝不让查询参数私下修改核心 KPI 的口径定义（`is_parameterized_template=False` 直接锁死防篡改）；仅对 YAML 显式声明的参数化分析模板开放 `allowed_filter_dims` 与 `allowed_quantiles` 白名单参数槽，同时严守物理粒度底线——**仅允许对 `DWD` 明细表（转译为 Trino `APPROX_PERCENTILE` / Doris & Spark `PERCENTILE_APPROX` / DuckDB `QUANTILE_CONT`）或已存分位草图列（`QuantileState`）的 `DWS` 表算分位数**，绝不允许对日均值/日汇总表二次求中位数，并将动态筛选条件通过 `ui_filter_badges` 透明回传前端展示。

```python
def compile_parameterized_measure_sql(
    model_bp: dict, measure_name: str, dsl: dict,
    lookup_resolver: DimensionLookupResolver | None = None, dialect: str = "trino",
) -> tuple[str, list[str]]:
    m_cfg = model_bp["param_measures"][measure_name]
    raw_col, grain_type = m_cfg["raw_col"], model_bp.get("grain_type", "detail")
    sketch_type = m_cfg.get("sketch_type")
    quantile, filter_mods = dsl.get("quantile"), dsl.get("filter_modifiers", [])
    dims, ui_badges = dsl.get("group_by_dims", []), []

    if not m_cfg.get("is_parameterized_template", False) and (filter_mods or quantile is not None):
        raise PermissionError(f"口径治理拦截：官方固化 KPI '{measure_name}' 严禁篡改内部过滤或分位算子")

    if quantile is not None:
        q_val = float(quantile)
        allowed_q = [float(q) for q in m_cfg.get("allowed_quantiles", [])]
        if q_val not in allowed_q:
            raise PermissionError(f"分位白名单拦截：'{measure_name}' 仅允许 {allowed_q}")
        if grain_type != "detail" and not sketch_type:
            raise ValueError(f"数学口径拦截：汇总表 {model_bp['table']} 无分位草图列，禁止求 P{int(q_val * 100)}")
        ui_badges.append(f"分位: P{int(round(q_val * 100))}")

    allowed_dims = set(m_cfg.get("allowed_filter_dims", []))
    cond_parts = []
    for mod in filter_mods:
        f_dim, f_op, f_val = mod["dim"], mod.get("op", "=").lower(), mod["val"]
        if f_dim not in allowed_dims:
            raise PermissionError(f"过滤维度白名单拦截：维度 '{f_dim}' 未在 allowed_filter_dims 授权")
        ui_badges.append(f"{f_dim}={f_val}")
        if f_dim in model_bp.get("lookup_bindings", {}) and lookup_resolver is not None:
            resolved = lookup_resolver.resolve_values(f_dim, f_val)
            if resolved is not None:
                codes, k_type = resolved
                col_ref = f"{model_bp['alias']}.{model_bp['lookup_bindings'][f_dim]['fact_foreign_key']}"
                lit = _format_typed_literal(codes[0], k_type) if f_op == "=" and len(codes) == 1 else f"({', '.join(_format_typed_literal(c, k_type) for c in codes)})"
                cond_parts.append(f"{col_ref} {'=' if f_op == '=' and len(codes) == 1 else 'IN'} {lit}")
                continue
        _, col_sql = model_bp["dims"][f_dim]
        c_type = m_cfg.get("dim_types", {}).get(f_dim, "VARCHAR")
        cond_parts.append(f"{col_sql} = {_format_typed_literal(f_val, c_type)}")

    val_expr = f"CASE WHEN {' AND '.join(cond_parts)} THEN {model_bp['alias']}.{raw_col} ELSE NULL END" if cond_parts else f"{model_bp['alias']}.{raw_col}"
    if quantile is not None:
        q_val = float(quantile)
        if sketch_type == "quantile_state":
            agg_expr = f"PERCENTILE_APPROX(PERCENTILE_UNION({val_expr}), {q_val})"
        elif dialect in {"doris", "starrocks", "spark"}:
            agg_expr = f"PERCENTILE_APPROX({val_expr}, {q_val})"
        elif dialect == "duckdb":
            agg_expr = f"QUANTILE_CONT({val_expr}, {q_val})"
        else:
            agg_expr = f"APPROX_PERCENTILE({val_expr}, {q_val})"
    else:
        agg_expr = f"{m_cfg.get('agg', 'SUM').upper()}({val_expr})"

    sub_q = sqlglot.select().from_(f"{model_bp['table']} AS {model_bp['alias']}")
    for d in dims:
        _, col_sql = model_bp["dims"][d]
        sub_q = sub_q.select(f"{col_sql} AS {d}").group_by(col_sql)
    sub_q = sub_q.select(f"{agg_expr} AS metric_val").where(
        f"{model_bp['alias']}.{model_bp['physical_hints']['partition_col']} >= '{dsl['start_date']}' "
        f"AND {model_bp['alias']}.{model_bp['physical_hints']['partition_col']} <= '{dsl['end_date']}'"
    )
    for w in cond_parts:
        sub_q = sub_q.where(w)
    return sub_q.sql(dialect=dialect, pretty=True), ui_badges
```

#### 6. 扩展算子六：单层后置窗口分析原语（`query_mode` Post-Join Window Pass）
> **适用场景与边界**：“各大区客诉率 Top 2 城市（`top_n_per_group`）”、“各城市订单占全国比重（`share_of_total`）”、“帕累托累计占比（`cumulative_pareto`）”及“组内密集排名（`rank`）”。**铁律：① 必须在多事实表对齐相除算出真实复合指标之后（外层包装 `cte_semantic_base`）再施加单层窗口**，绝不允许在单表 CTE 内提前 `LIMIT` 截断导致低单量高客诉率城市被误丢；**② 通过 Flat CTE Hoisting 平铺提升 CTE 列表（严禁生成嵌套 `WITH`）**，兼容五方言并硬拦截多级套娃嵌套（超纲嵌套平滑交由第二轨）。

```python
from sqlglot import exp as _exp


def apply_post_join_query_mode(
    base_sql: str, query_mode: dict, dialect: str = "trino", metric_additivity: str | None = None
) -> str:
    if "sub_mode" in query_mode or "pipes" in query_mode:
        raise ValueError("复杂度边界拦截：query_mode 仅支持单层后置窗口变换，多级嵌套请分流至第二轨")

    mode, metric_col = query_mode["mode"], query_mode["metric"]
    additivity = metric_additivity or query_mode.get("metric_additivity", "additive")
    if mode in {"share_of_total", "cumulative_pareto"} and additivity in {"non_additive", "ratio", "derived_ratio", "quantile", "semi_additive"}:
        raise ValueError(f"数学口径拦截：不可加指标 (additivity={additivity}) 严禁使用 {mode} 累加占比")
    part_cols = query_mode.get("partition_by", [])
    part_sql = f"PARTITION BY {', '.join(part_cols)} " if part_cols else ""

    ast = sqlglot.parse_one(base_sql, read=dialect)
    existing_ctes = list(ast.args["with_"].expressions) if ast.args.get("with_") else []
    ast.set("with_", None)
    ast.set("order", None)
    ast.set("limit", None)
    all_ctes = [*existing_ctes, _exp.CTE(this=ast, alias=_exp.TableAlias(this=_exp.to_identifier("cte_semantic_base")))]

    if mode == "top_n_per_group":
        top_k = int(query_mode["top_k"])
        ranked_q = sqlglot.select("*", f"ROW_NUMBER() OVER ({part_sql}ORDER BY {metric_col} DESC NULLS LAST) AS _rn").from_("cte_semantic_base")
        all_ctes.append(_exp.CTE(this=ranked_q, alias=_exp.TableAlias(this=_exp.to_identifier("cte_ranked"))))
        outer = sqlglot.select("*").from_("cte_ranked").where(f"_rn <= {top_k}").order_by(f"{', '.join(part_cols)}, _rn ASC" if part_cols else "_rn ASC")
    elif mode == "share_of_total":
        outer = sqlglot.select("*", f"{metric_col} * 1.0 / NULLIF(SUM({metric_col}) OVER ({part_sql.strip()}), 0) AS share_ratio").from_("cte_semantic_base")
    elif mode == "cumulative_pareto":
        base_cols = [c.alias_or_name for c in ast.expressions]
        all_ctes.append(_exp.CTE(
            this=sqlglot.select(
                "*",
                f"{metric_col} * 1.0 / NULLIF(SUM({metric_col}) OVER ({part_sql.strip()}), 0) AS share_ratio",
                f"SUM({metric_col}) OVER ({part_sql}ORDER BY {metric_col} DESC, {base_cols[0]} ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) * 1.0 / NULLIF(SUM({metric_col}) OVER ({part_sql.strip()}), 0) AS cumulative_share",
            ).from_("cte_semantic_base"),
            alias=_exp.TableAlias(this=_exp.to_identifier("cte_pareto")),
        ))
        outer = sqlglot.select("*").from_("cte_pareto").order_by("cumulative_share ASC")
    elif mode == "rank":
        outer = sqlglot.select("*", f"DENSE_RANK() OVER ({part_sql}ORDER BY {metric_col} DESC NULLS LAST) AS metric_rank").from_("cte_semantic_base")
    else:
        raise ValueError(f"不支持的后置窗口原语: {mode}")

    outer.set("with_", _exp.With(expressions=all_ctes))
    return outer.sql(dialect=dialect, pretty=True)
```

> **架构克制边界（为什么在 90% 处停手？）**：剩余 **10%~15%** 极长尾查询（如用正则临时提取备注乱码文本、多级 `WITH RECURSIVE` 递归展开、多层管道窗口嵌套或 200 行复杂拉链表 ETL 加工），绝不强行塞进 JSON DSL（否则 DSL 会膨胀成一套残废版 SQL），而是平滑交由**第二轨（受控 Text-to-SQL）**。

#### 双轨制在全链路中的“共用”与“分叉”（附第二轨「血缘 vs 关联图谱隔离」与三项 Join 风控 AST 安检员）：
- **前序语义召回 100% 共用，严密区分“同层关联外键”与“上下游加工血缘”**：
  - 入口统一走 ES 8.x+ 混合检索。“半命中”长尾查询直接复用已锁定的权威表与官方过滤公式，并注入**横向可关联外键图谱（Join Graph：历史高频验证过的同层 `JOIN ON` 对 + 公共维表）**；而**纵向加工血缘（`ODS -> DWD -> DWS`）仅在汇总表缺细粒度字段时作下钻选表导航**，严禁让大模型把上下游派生表拼进同一张查询做 `JOIN`。
  - **前端亮黄牌强提示**：所有第二轨生成的结果必须显式打标返回：「*当前结果由受控探索 SQL 生成，非语义层官方认证口径，请核对后使用*」。
- **`sqlglot` 切换为粒度感知安检员（分区/分桶 + 多表 Join 三项风控）**：

```python
from sqlglot import exp


def _check_join_has_equi_col_pair(join_node: exp.Join) -> bool:
    on_expr = join_node.args.get("on")
    if join_node.args.get("using"):
        return True
    if not on_expr:
        return False
    for eq in on_expr.find_all(exp.EQ):
        l_cols = {c.table.lower() or c.name.lower() for c in eq.left.find_all(exp.Column)}
        r_cols = {c.table.lower() or c.name.lower() for c in eq.right.find_all(exp.Column)}
        if l_cols and r_cols and l_cols != r_cols:
            return True
    return False


def validate_fallback_llm_sql(
    raw_sql: str,
    table_partition_map: dict[str, str],
    bucket_cols: set[str],
    dialect: str = "trino",
    max_physical_tables: int = 4,
    dim_prefixes: tuple[str, ...] = ("dim.", "dim_"),
) -> None:
    """第二轨粒度感知安检员：只读/LIMIT/分区/裸分桶键 + 物理表上限 + 物理表笛卡尔积拦截 + 同块双事实表未预聚合裸JOIN拦截"""
    parsed_list = sqlglot.parse(raw_sql, read=dialect)
    if len(parsed_list) != 1 or parsed_list[0] is None:
        raise ValueError("安全拦截：禁止多条 SQL 语句拼接")
    ast = parsed_list[0]

    if not isinstance(ast, (exp.Select, exp.Union)):
        raise ValueError("安全拦截：仅允许只读 SELECT / WITH / UNION 查询")
    if ast.find(exp.Insert, exp.Update, exp.Delete, exp.Drop, exp.Create, exp.Alter):
        raise ValueError("安全拦截：检测到写操作或 DDL AST 节点")
    if ast.args.get("limit") is None:
        raise ValueError("安全拦截：探索性查询最外层必须显式携带 LIMIT")

    cte_names = {cte.alias_or_name.lower() for cte in ast.find_all(exp.CTE)}
    all_physical_tables: set[str] = set()

    for sel in ast.find_all(exp.Select):
        where_node = sel.args.get("where")
        where_cols = {c.name.lower() for c in where_node.find_all(exp.Column)} if where_node else set()
        from_clause, joins = sel.args.get("from_") or sel.args.get("from"), sel.args.get("joins") or []
        from_tables = [t for t in from_clause.find_all(exp.Table) if t.find_ancestor(exp.Select) is sel] if from_clause else []
        join_pairs = [(j, t) for j in joins for t in j.find_all(exp.Table) if t.find_ancestor(exp.Select) is sel]
        local_phys_facts: set[str] = set()

        for tbl in from_tables + [t for _, t in join_pairs]:
            t_short = tbl.name.lower()
            t_full = f"{tbl.db}.{tbl.name}".lower() if tbl.db else t_short
            if t_full in cte_names or t_short in cte_names:
                continue
            all_physical_tables.add(t_full)
            if not (t_full.startswith(dim_prefixes) or t_short.startswith("dim_")):
                local_phys_facts.add(t_full)
            req_part = table_partition_map.get(t_full) or table_partition_map.get(t_short)
            if req_part and req_part.lower() not in where_cols:
                raise ValueError(f"性能拦截：物理表 {t_full} 所在查询块缺少分区裁剪字段 {req_part}")

        if len(local_phys_facts) >= 2:
            raise ValueError(f"Join 扇出拦截：同一查询块禁止多张物理事实表 {sorted(local_phys_facts)} 未预聚合直接裸 JOIN")
        if len(from_tables) > 1:
            raise ValueError("Join 风险拦截：检测到隐式多表笛卡尔积，请改为显式 JOIN ON 关联")
        for j_node, tbl in join_pairs:
            t_short = tbl.name.lower()
            t_full = f"{tbl.db}.{tbl.name}".lower() if tbl.db else t_short
            if t_full in cte_names or t_short in cte_names:
                continue
            if (j_node.kind or "").upper() == "CROSS" or not _check_join_has_equi_col_pair(j_node):
                raise ValueError(f"Join 风险拦截：物理表 {t_full} 缺少跨表等值关联键 (禁止 CROSS JOIN 或 ON 1=1)")

        if where_node:
            for eq in where_node.find_all((exp.EQ, exp.In)):
                used_cols = {c.name for c in eq.this.find_all(exp.Column)}
                if (used_cols & bucket_cols) and not isinstance(eq.this, exp.Column):
                    raise ValueError(f"分桶裁剪保护：分桶列 {used_cols & bucket_cols} 外层禁止包裹函数，请改为裸列比较")

    if len(all_physical_tables) > max_physical_tables:
        raise ValueError(f"Join 上限拦截：单次兜底查询最多关联 {max_physical_tables} 张物理表")
```

```mermaid
flowchart TD
    IN["用户提问 (100% 统一入口)"] --> S1["【共用入口】ES 8.x+ 原子混合检索 (BM25 + 向量 RRF -> Top-8 卡片)"]
    S1 --> JUDGE{"主大模型核对公式、白名单模板与查询形态"}

    JUDGE -->|"85%~90%: 核心KPI / 白名单分位模板 / 单层后置窗口 / 圈人"| T1_DSL["大模型填极简 JSON DSL (含 query_mode / 白名单参数)"]
    T1_DSL --> T1_COMP["【轨一: sqlglot 当组装器】确定性编译 SQL (拆CTE + Zero-Join + 分区/分桶下推 + 后置窗口)"]

    JUDGE -->|"约10%: 权威表/口径命中, 但含正则/复杂嵌套 (半命中复用)"| T2_HALF["复用权威表与公式 + 注入同层合法 JOIN ON 图谱 (血缘仅下钻导航)"]
    JUDGE -->|"约5%: 全部假阳性拒识, 未收录冷门野表 (全未命中)"| T2_MISS["回退数据地图 table search (按健康分重排) + 拉物理列/分区"]

    T2_HALF --> T2_LLM["【轨二: 大模型当编写员】受控约束下手写 SQL"]
    T2_MISS --> T2_LLM
    T2_LLM --> T2_SAFE["【共用安检: sqlglot 安检员】只读 / 必带分区 / 裸分桶 / 多表Join风控 / LIMIT"]

    T1_COMP --> EXEC["透传用户 RBAC 执行查询 (或研发侧回填 IDE SQL Diff)"]
    T2_SAFE --> WARN["强制附加「非语义层标准口径」黄牌执行返回"]
    WARN --> FLY["双门槛去噪(成功+跨N用户+无负反馈) -> AST聚类 -> 提炼工厂自动推 Git YAML PR"]
```

### 5.4 验证成熟度分级与编译器 12 大对抗场景实测报告（`sqlglot 30.21` + `DuckDB 2.0`）

为客观界定技术成熟度、避免把“本地 AST/沙箱验证”夸大成“全引擎生产就绪”，我们将验证体系严格划分为 **L1~L4 四个层级**，本节全部 12 项对抗实验当前完成度定位如下：

| 验证层级 | 验证范围与证明力 | 本文档当前覆盖状态 |
| :--- | :--- | :--- |
| **L1：AST 解析与双向转译验证** | 验证输出 SQL 可被对应方言语法器无误解析 | **已完成**：Trino / Doris / StarRocks / Spark / DuckDB 五方言 AST 双向校验通过 |
| **L2：DuckDB 样本真值执行验证** | 构造含扇出、NULL、断点日期、重复尝试、跨行缺失的对抗样本，验证算术结果与参考真值完全一致 | **已完成**：12 大对抗场景在 Python `sqlglot 30.21.0 + DuckDB 2.0.1` 全部执行 PASS |
| **L3：目标引擎真机集成验证** | 在实际 Doris / StarRocks / Trino / Spark 集群校验函数签名（如 StarRocks 数组型 `window_funnel`）、`EXPLAIN` 裁剪生效 | **待验收门禁**：各目标生产引擎上线前必须执行的 CI 集成用例 |
| **L4：生产历史 SQL 回放验证** | 抽取线上历史报表结算数据对比偏差、延迟与大表扫描资源消耗 | **待验收门禁**：上线灰度前与数仓 Owner 对账签字 |

12 大对抗陷阱场景本地 L1/L2 实测结果如下：

| 实验编号与测试场景 | 注入的对抗陷阱数据（Adversarial Trap Data） | 裸写/粗糙 SQL 的典型错误结果 | 编译器实测执行产出与校验结果 |
| :--- | :--- | :--- | :--- |
| **Exp 1：双 `1:N` 事实表裂谷陷阱 & 维表裁剪** | 上海 2 笔订单（共 300 单）+ 5 条客诉行（含重复 ID 与无效单，去重有效 3 单）；北京有单无客诉；苏州有客诉无订单；另含 10 月界外脏分区 | 事实表直连 `JOIN` 导致上海订单膨胀 5 倍算成 `1500` 单（客诉率错算为 `20.0`）；且多余关联未使用的场站维表 | **PASS**：上海 `100.0`（习惯占比 `0.75`）、北京 `0.0`、苏州 `NULL`（零除零崩溃）；未使用的 `dim_station_info` 被完全裁剪 |
| **Exp 2：动态维表字典同步（别名/IN 列表）与裸整型分桶内推** | 从 `dim.dim_city_info` 动态拉取标准名与简称（`'上海'/'沪' -> 310000`, `'北京'/'京' -> 110000`）；分别传入简称 `'沪'` 与 `IN ['沪', '北京市']` | 仅在维表过滤中文名导致事实表全桶盲扫，或写成字符串 `'310000'` 引发隐式 `CAST`；硬编码静态字典漏掉简称 | **PASS**：无硬编码字典，两张事实表 CTE 内部均精准注入裸整型 `city_code = 310000` 及 `IN (310000, 110000)` 并精确出数 |
| **Exp 3：不可加比率跨日聚合** | Day1 小样本 `5/10 (50%)`，Day2 高峰日 `95/990 (9.6%)` | 对日比率求算术平均 `AVG` 算成 **`29.8%`** | **PASS**：先求和分子分母再相除，精确产出 **`10.0%`（`0.1000`）** |
| **Exp 4：同环比当期跌零与新开城** | 上海 `200 -> 250`；杭州上期 `100`、当期跌零无行；成都当期新开城 `80` | `curr - prev` 在杭州当期无行时算出 `NULL - 100 = NULL`（漏报暴跌） | **PASS**：`COALESCE(curr, 0)` 精准算出上海 **`+25.0%`**、杭州 **`-100.0%`**、成都 `NULL` |
| **Exp 5：半可加库存快照 & 7日滚动** | 2 个换电站连续 3 天上报在库电池数（期末分别为 `20` 与 `15`，3 天行累加为 `89`） | 直接 `SUM` 把 3 天库存累加算出 **`89` 块** | **PASS**：`ROW_NUMBER() = 1` 精确产出期末真实库存 **`35` 块**，滚动窗口均值 `29.67` |
| **Exp 6：3 步时间窗漏斗多次尝试陷阱** | `u1` 30min 内走完；`u2` 超时；`u3` 逆序；**`u4` 早上 9 点首次浏览未转化，下午 14:00~14:12 第二次浏览走完 3 步** | 用 `MIN(ts)` 取首次浏览时间 `09:00`，将真实转化用户 `u4` 误判超时丢弃，错算为 `(4, 1, 1)` | **PASS**：递进时间链准确识别 `u4` 第二次转化，产出 **`(4 -> 2 -> 2)`**；Doris 方言精准生成 `window_funnel(1800, 'default', ...)` |
| **Exp 7：二次嵌套个体分档占比** | 同一用户跨多日多笔换电记录，需先汇总到人再按 `1次 / 2-5次 / 5次+` 分档 | 单层 `GROUP BY` 按单日行数错误分档 | **PASS**：一阶到人、二阶分档窗口占比精确产出 `50% / 25% / 25%`（总和严格 `1.0`） |
| **Exp 8：第二轨 AST 安检员对抗拦截（含多表 Join 三项风控）** | 合法“双预聚合 CTE 外层 JOIN” & “事实表 + 维表 JOIN”；对比拦截：`UNION` 偷扫、`CAST(bucket)`、物理表 `CROSS JOIN`、`ON 1=1`、双事实表未预聚合裸 `JOIN`、`>4` 张表 | 传统正则无法识别双事实表裸直连，或误杀合法的 CTE 外层预聚合关联 | **PASS**：合法 CTE 双表聚合放行；**8 类恶意/高危 SQL 全部拦截** |
| **Exp 9：纯过滤 `Zero-Join` 极致裁剪 & 无分组回退** | 业务仅筛选 `city = '沪'` 求上海总客诉率与习惯占比（`group_by_dims = []`）；对比测试未收录别名 `'申城'` 的回退路径 | 既多余生成 `LEFT JOIN dim_city_info`，或在空 `dims` 时 `ON ""` 语法崩溃 | **PASS**：**SQL 中完全消除 `dim_city_info`（`Zero-Join`）**，通过 `CROSS JOIN` 精准产出 `(100.0, 0.75)` 且 5 方言全部通过；未命中别名时自动安全回退维表 `LEFT JOIN` |
| **Exp 10：核心 KPI 锁死 + 白名单参数化分位数（`P50`）与粒度防错** | `dwd_swap_order_detail` 含上海高峰 `[120,150,180,210,600]` 与非高峰 `[30,40,50]`；对比测试：核心固化 KPI 传 `filter`、传未在 YAML `allowed_filter_dims` 授权的 `station_type`、传 `0.75`、在无草图 `DWS` 表求分位 | 对 DWS 日均值误算假中位数；或任意篡改核心 KPI 口径 | **PASS**：白名单下精确产出 `P50 = 180.0` 且 `Trino APPROX_PERCENTILE` / `Doris PERCENTILE_APPROX` 双通；**核心 KPI 防篡改、未授权 `station_type` / `0.75`、DWS 无草图求分位全部拦截** |
| **Exp 11：单层后置窗口原语（分组内 `TopK` + 帕累托累计占比 + 防套娃）** | 华东 3 城：南京仅 50 单但万单客诉率最高 `200.0`、上海 `100.0`、杭州 1000 单但客诉率仅 `10.0` | 在单表 CTE 提前 `LIMIT` 截断导致丢掉小单量高客诉率的南京；或生成嵌套 `WITH` 语法在 Doris/Spark 报错 | **PASS**：Flat CTE 提升后先算跨表比率再取大区 Top 2，精准产出 **`[('南京', 200.0), ('上海', 100.0)]`**、帕累托尾项精确 `1.0`、5 方言 AST 全通且拦截多级嵌套套娃 |
| **Exp 12：三事实表 Spine 合并 + 防静默丢过滤 + 闰年自然月/补全滑窗/StarRocks 漏斗** | 三表：上海仅 A 表有单(`1`)，杭州仅 B(`2`)/C(`3`)表有客诉与评价；同时测不支持过滤维度 `station_type`、`LIKE` 操作符、`2024-03` 闰年环比、断档 7 日序列与比率算 `share_of_total` | 均连首表 `FULL JOIN` 把杭州拆成两行；部分表不支持过滤维度时静默丢条件；30天偏移漏闰年 2/29；比率错算总和占比 | **PASS**：`cte_dim_spine + LEFT JOIN` 将杭州精准合并为单行 **`('杭州', None, 2, 3)`**；`normalize_semantic_dsl` 兼容外部 JSON；不支持过滤/操作符零静默报错；闰年自然月 `2024-02-29`、补零 7 日均值 `2.0`、StarRocks `[conds]` 漏斗及比率禁算 `share_of_total` 全部通过 |

### 5.5 为什么真正“面向 Agent 而非面向人”？— Agent-Native 协议契约层与 LLM 权责边界

很多“数据平台 + AI”方案的通病在于：**仅仅把给人类前端页面调用的 REST API 或重型 SQL 执行器原封不动套一层 Function Calling，就自称“面向 Agent”。** 然而，LLM 与人类工程师在认知机制上存在四个本质缺陷——**有限上下文窗口、概率生成幻觉、遇裸堆栈异常容易死循环重试、缺乏团队隐性常识**。因此，这套语义层一旦下沉为独立平台服务（通过 **MCP Server + 统一 CLI** 对外暴露），其协议层必须按 **Agent-Native（Agent 一等公民）** 标准重构：

#### 1. 面向人（Human-First API）vs 面向 Agent（Agent-Native Protocol）的四大本质差异

| 维度 | 传统面向人类前端的平台接口 | 本架构 Agent-Native 语义层协议契约 | 针对的 LLM 认知缺陷 |
| :--- | :--- | :--- | :--- |
| **信息披露粒度** | 一次性返回整张宽表 80 列完整 Schema 或前端翻页列表 | **三级渐进式上下文披露**：`Discover (150字摘要卡)` → `Inspect (展开公式与合法维度/边)` → `Execute (有界摘要入窗 + /artifacts/D1 只读指针)` | 防止无关列与万行大结果撑爆 Context Window、稀释注意力 |
| **错误返回语义** | 抛出 HTTP 500 或底层 Trino/Doris 几十行 Java 栈日志 | **四态结构化自愈错误契约**：返回 `error_category`、`violated_rule`、`allowed_whitelist`、`recovery_hint` | 让 LLM 读懂错因并执行 **Reflection 定向自愈重写**，而非盲目死循环重试 |
| **副作用与成本验证** | 点击即直接提交重算 SQL 或弹窗报抽象语法错误 | **`Dry-Run` 沙箱试算原语**：无副作用返回编译 SQL、分区/裸分桶裁剪命中证明与 `Zero-Join` 状态 | 先验验证语义合规与扫描成本，高危操作再交人类监督位拍板 |
| **消费主权与人机分工** | 人在 BI/IDE 点菜单拼参数 | **多专职 Agent 一等公民并发消费**，人类退居 **Human-on-the-Loop 监督平面**（委派目标、点选消歧、审批高危草稿） | 释放多 Agent 自治检索与取证能力，同时将高风险变更锁死在人类确认门控前 |

#### 2. 四大 Agent-Native 协议原语设计

1. **三级渐进式上下文披露协议（Progressive Context Disclosure）**：
   - **Stage 1 · `discover_semantic_cards`（粗排轻量发现）**：ES 8.x+ 混合检索仅返回 Top-8 个 150 字“富化对象卡片”（中文名、分子分母公式摘要、`status` 认证标识、所属域），单轮仅消耗约 1,000 Token；
   - **Stage 2 · `inspect_semantic_contract`（按需展开契约）**：仅对主 LLM 锁定的 1~2 个候选对象展开完整约束——包括 `allowed_dimensions`、`allowed_quantiles`、`immutable` 标志、内存 Semantic DAG 邻接合法 `JOIN ON` 边，以及动态字典样本；
   - **Stage 3 · `execute_or_compile`（有界摘要与指针隔离）**：执行结果只把聚合小表、口径徽章（`ui_filter_badges`）与溯源数值摘要送入上下文；若为 Track 2 明细探查，超过 50 行的明细强制落盘 **`/artifacts/D1` 只读指针**，严禁裸明细冲刷对话历史。
2. **四态结构化自愈错误契约（Actionable Error Semantics → 严格仅做无损语法/等价自愈，严禁篡改用户需求）**：
   当编译器或 AST 安检员拦截异常输入时，返回一个明确动作分类与恢复提示的 JSON（**铁律：自愈仅允许修复字段名/类型/语法写法，绝不允许自动删除用户原有的业务筛选条件导致静默错算**）：
   ```json
   {
     "error_category": "SELF_HEAL_REWRITE",
     "violated_rule": "BUCKET_COL_WRAPPED_BY_CAST",
     "message": "Track-2 SQL 对分桶列 city_code 包裹了 CAST 函数，将破坏分桶裁剪",
     "recovery_hint": "请保持等号左侧 city_code 为裸整型比较（例如 city_code = 310000），勿改写业务筛选值后重新提交编译。",
     "max_reflection_retries": 2
   }
   ```
   - `SELF_HEAL_REWRITE`：仅用于修复语法错误、外部 DSL 别名格式、分桶列包裹函数等**等价技术改写**（限 2 轮），绝不删改业务条件；
   - `ASK_USER_CLARIFY`：多义指标撞车，或用户请求的过滤维度（如 `station_type`）未在当前模板授权时，向监督平面弹出确认卡询问“是否切换明细探索（挂黄牌）”，绝不擅自去掉条件；
   - `FALLBACK_TRACK2_ALLOWED`：经确认或明确超出建模能力边界时，携带已发现的权威表与合法外键边降级进入 Track 2；
   - `ESCALATE_HUMAN_APPROVAL`：触发核心 KPI 防篡改、`DWS` 汇总表非法求分位或高危扫描预算超限时，硬熔断并上报人类监督平面。
3. **`Dry-Run` 沙箱试算原语（`compile_semantic_dsl(dry_run=True)`）**：
   研发 IDE Agent 与自治巡检 Agent 可先以 `dry_run=True` 预编译，拿到方言 SQL、是否命中 `Zero-Join` 裁剪、裸分桶键内推证明及 `EXPLAIN` 预估扫描量，再决定回填 IDE Diff 还是正式下发执行。
4. **多 Agent 一等公民并行消费架构**：
   同一套 MCP / CLI 语义网关同时支撑 **BI 对话查数 Agent**、**用户画像运营圈人 Agent**、**自治异动归因 Agent** 与 **数仓研发 IDE Agent**，彻底终结“每个 Agent 团队各自维护一套切块向量库”的重复建设。

#### 3. 全链路权责边界矩阵：LLM 在哪发力？确定性系统在哪接管？

为方便架构评审与面试拆解，下表严格标明了语义层 6 个物理与逻辑层级中 **🤖 LLM 推理决策**、**⚙️ Zero-LLM 确定性代码**、**🛡️ 物理硬护栏** 与 **👤 人类监督位** 的真实分工：

| 架构层级 | 核心模块 / 步骤 | 执行主体 | 具体职责与切分理由（为什么交给它） |
| :--- | :--- | :---: | :--- |
| **Layer 1 · Agent 运行时 & 监督平面** | 意图路由、Top-8 公式消歧 (填 DSL)、Reflection 错误重写、口径归因解读 | 🤖 **LLM 推理** | 负责非确定性的自然语言理解、多义公式裁决、按自愈提示改写 DSL 与最终透明解释。 |
| **Layer 1 · 人类监督平面** | 委派分析目标、多口径单选点选、Track-2 黄牌确认、Git YAML PR 审批 | 👤 **人类监督** | Human-on-the-Loop：把高风险决策权与官方口径准入权留在人手里，反哺同义词飞轮。 |
| **Layer 2 · Agent-Native 协议层** | 三级渐进披露裁剪、四态错误契约封装、`Dry-Run` 试算、`/artifacts/D1` 指针隔离 | ⚙️ **确定性代码** / 🛡️ **硬护栏** | 严格控制进入 LLM 上下文的 Token 预算与错误信息结构，防止上下文污染与盲目死循环。 |
| **Layer 3 · 检索与字典解析层** | ES 8.x+ 原子对象 RRF 召回、内存 Semantic DAG 走边、`DimensionLookupResolver` 字典转码 | ⚙️ **确定性代码** | 100% 代码级检索与双向编码映射（`'沪' → INT 310000`），杜绝 LLM 瞎猜表名与编码值。 |
| **Layer 4 · 双轨编译与安检层** | **Track 1**：`sqlglot` 5步编译器（拆 CTE / `cte_dim_spine` / `Zero-Join` / 裸桶键 / 分位数 / Flat CTE 窗口） | ⚙️ **Zero-LLM** | **设计覆盖 85%~90% 主流查数**：确定性防扇出与比率误算、受控 AST 子集多方言转译。 |
| **Layer 4 · 双轨编译与安检层** | **Track 2**：受控 Text2SQL 生成（仅 10%~15% 兜底）+ AST 6道安检员 + 前端黄牌 | 🤖 **LLM** + 🛡️ **AST 硬护栏** | LLM 仅在溢出时写探索 SQL；AST 硬拦截写操作、全表扫、`>4` 表、物理 `CROSS JOIN` 与未聚合多事实表直连。 |
| **Layer 5 · 供给冷启动与保鲜层** | 离线提炼工厂（`sqlglot` 抽骨架 + LLM 补同义词）、Git SSOT、`content_sha256` 同步、DDL 秒级熔断、回流 PR 飞轮 | ⚙️ **AST/CI** + 🤖 **LLM 辅助** + 🛡️ **熔断器** | 结构骨架与合规校验靠 AST/`EXPLAIN`；LLM 只补业务描述；物理删改列触发秒级 `sql_template_valid=false` 防投毒。 |
| **Layer 6 · 多方言执行底座** | Trino / Apache Doris / StarRocks / Spark SQL / DuckDB 2.0 | ⚙️ **确定性引擎** | 透传用户 RBAC 权限执行，12 大对抗陷阱场景已在 `sqlglot 30.21 + DuckDB 2.0` 完成 L1/L2 验算。 |

### 5.6 Agent 端到端语义理解评测体系与静默错误率（Silent Error Rate）防控

哪怕底层 `sqlglot` 编译器做到 100% 确定性，只要上层 Agent **选错了指标、看错了时间口径（把下单日当投诉受理日）、或者静默漏掉了用户的排除条件**，最终依然会给业务方呈现一组“格式优雅、数字全错”的危险答案。因此，与编译器同等重要的是建立覆盖 **Retrieval → Selection → DSL → Execution** 四阶段的持续黄金评测流水线（建议每次 Prompt、YAML 或索引变更 CI 门禁拦截）：

| 评测指标 | 评估阶段与判定准则 | 上线回归参考目标线 |
| :--- | :--- | :--- |
| **`Recall@8`** | 正确语义对象（指标/维度/模板）进入 ES 混合召回 Top-8 卡片的比例 | `>= 96%`（未命中即需补 `synonyms` 或丰富卡片文本） |
| **指标与口径选准率** | 面对多相似口径（如“当期受理客诉率” vs “订单7日归因客诉率”）是否精准选中唯一匹配项或正确触发反问 | `>= 93%` |
| **DSL 语义准确率** | 提取的时间窗、`dimensions`、过滤值、排序与 `quantile` 参数与人工黄金标注（Golden DSL）完全一致 | `>= 92%` |
| **拒识准确率** | 语义层未收录或超白名单能力的需求，是否准确识别并拒识/降级 Track-2 挂黄牌，而非硬套假阳性 | `>= 90%` |
| **澄清有效率** | 仅在真正多义或缺失必填要素时触发反问；单义问题不无故打断用户 | `>= 88%` |
| **端到端数值一致率** | Agent 最终返回给用户的核心答案数值与人工基准 SQL 结果在容差内完全一致 | `>= 90%` |
| **静默错误率（Silent Error Rate，最高红线）** | 未报错、未挂黄牌、未反问澄清，却输出了**错误口径/丢条件/扇出错误数字**的样本占比 | **硬红线 `< 1%`**（任何版本静默错误率超限一票否决上线） |

---

## 第六章：站在架构师 / 面试官视角的语义层专项深度拷问（6 题）

### Q1：为什么你说在结构化数仓场景下，照搬“飞书文档 + DDL + 历史 SQL 切块向量 RAG”是一条高折腾低准确率的弯路？“YAML 契约 + 原子对象索引”是怎么从根源解决切块撕裂和历史脏切片投毒的？

- **🎯 面试官考察意图**：考察候选人是否真正踩过数据类 RAG 的深水区大坑，能否从第一性原理看透“非结构化文本检索”与“结构化严谨计算”的本质冲突。
- **⚡ 30秒高分总纲**：切块 RAG 的核心错误在于**把强耦合的结构化计算逻辑切成了离散的文本碎片**，既撕裂了分子分母与关联基数，又在表结构演进时留下无法定点清除的旧 SQL 脏切片。我们改用 **Git YAML 强类型契约 + `object_fqn` 原子对象级索引（不切块）**，让每个指标连同它的表映射、Join 基数、同义词和黄金问法作为一个不可分割的原子单元存储与覆盖更新，从物理机制上消灭了逻辑撕裂与历史残余污染。
- **🔍 架构与工程落地细节**：
  1. **完整语义原子替代任意字数 Chunk**：在我们的 ES 索引里没有“第 3 段切片”的概念，1 个 `Metric` 或 `Tag` 就是 1 条以 `object_fqn` 为 `_id` 的文档；一旦命中，内存语义图直接取出完整的分子、分母、维表关联树，绝不可能出现“拿了分子漏了分母”。
  2. **同生共死的生命周期治理**：黄金示例（`verified_queries`）和同义词直接内嵌在该指标 YAML 节点下。当上游字段改名或口径废弃时，修改或删除 YAML 触发 CI 按 `object_fqn` 幂等覆盖或 `DELETE` 单条记录，旧公式和旧示例瞬间同步消失，零脏切片残留。
- **🛡️ 二阶追问防御**：
  - *追问：“那业务团队写的长篇飞书业务背景分析文档（比如解释某项换电补贴政策为什么在 10 月调整）难道就完全不用了吗？”*  
    **回答**：分层治理、各司其职！**“怎么算数字（取数口径与选表）”** 100% 归口到结构化 YAML 语义层与确定性编译器；而 **“为什么变了（业务事件背景、运营活动排期日历）”** 属于真正的非结构化叙事知识，可以在出完准确数字后的“归因解读阶段”按需检索业务事件日历库辅助解释，绝不让非结构化文档去干扰底层 SQL 的生成逻辑。

---

### Q2：检索底座选型中，为什么锁定 ES 8.x+（自定义业务词典 + 多字段加权 BM25 + 富化卡片向量 + RRF），相比裸 PG、OLAP 倒排或重型图数据库赢在哪里？

- **🎯 面试官考察意图**：考察检索引擎选型的实战品味——既懂底层相关性算法细节（分词、Field Boosting、Pre-filter、RRF），又懂基础设施复用成本。
- **⚡ 30秒高分总纲**：语义对象检索是典型的**“短文本、强结构、重专有名词”**检索。重型图库常沦为脆弱的子串匹配且运维双写极重；裸 PG 原生中文分词与 BM25 较弱；OLAP 倒排缺少字段级权重与原生融合排序。锁定 **ES 8.x+** 既能直接复用数据地图现有集群（零新增组件），又能把**企业自定义词典、多字段差异化 Boosting（`label^5` vs `description^1`）、标量 Pre-filtering 和原生 RRF 双路融合**一次拉满到检索效果天花板。
- **🔍 架构与工程落地细节**：
  1. **专有名词保真与字段梯度**：挂载自定义业务词库确保业务缩写与品牌黑话不被切碎；`multi_match` 赋予标准名（`^5`）、同义词（`^4`）、黄金问法（`^3`）远高于描述（`^1`）的精确匹配权重。
  2. **150 字富化卡片（Enriched Object Card）稠密向量互补**：把指标名、同义词、主题域、分子分母自然语言描述和典型问法拼成富化文本算 Embedding，弥补用户口语表述与官方术语零字面重合时的召回盲区，再经 ES 原生 RRF 融合。
  3. **几万规模下的精确过滤优势**：Pre-filter 先锁定 `sql_template_valid: true` 及授权域，几万级向量无近似丢失，单次查询 10~20ms 内稳定返回高质量 Top-8。
- **🛡️ 二阶追问防御**：
  - *追问：“为什么不在 ES RRF 后面再接一个独立的 `bge-reranker-large` Cross-Encoder 精排服务？”*  
    **回答**：两个原因：第一，通用开源 Reranker 没学过企业私有的分子分母数理逻辑，它分不清“换电次数占比”和“换电人数占比”在业务口径上的本质差异，反而可能把字面顺眼的排错；第二，粗排 Top-8 张卡片总共才 1000 多 Token，直接交给主推理大模型对照分子分母公式做精排，**不仅业务判别准确率更高，还能同时完成“多义反问 / 假阳性拒识 / 双原子组合”的智能决策**，省掉了一整套 GPU Reranker 推理服务的部署与延迟开销。

---

### Q3：线上用户问模糊业务词不可能每次刚好一对一命中指标，你的“Top-K 宽召回 + 主 LLM 公式级四路分流”是如何处理多口径撞车、假阳性干扰与未收录回退的？

- **🎯 面试官考察意图**：考察候选人对真实复杂生产鲁棒性（Edge Cases & Ambiguity Handling）的设计深度，看系统会不会“指鹿为马”。
- **⚡ 30秒高分总纲**：我们严守**“检索层宽进防漏，决策层严出防猜”**原则。ES 每次固定返回 Top-8 候选及其完整公式定义，主大模型绝不盲信 Top-1，而是核对分子分母与允许维度白名单后走严格的四路分流：**唯一吻合才填 DSL、多口径撞车或命中未认证 `candidate` 强制反问用户、全是沾边假阳性则主动拒识回退数据地图物理表、仅有基础原子则透明组合计算**。
- **🔍 架构与工程落地细节**：
  1. **多义撞车结构化消歧与同义词飞轮**：当 Top-8 中出现 2 个以上语义均讲得通但计算公式不同的指标时，契约禁止模型擅自二选一，必须渲染带中文分子分母对比的单选确认卡；用户点击后不仅当轮精准出数，点击行为还会沉淀为隐式反馈，审核后自动追加至目标指标的 `synonyms`。
  2. **假阳性拒识与亮牌降级**：当 Top-8 指标的分子分母均与用户问题不符（例如问渗透率只捞出低分率），模型主动放弃语义工具，降级调用数据地图搜表走带分区/`LIMIT` 护栏的受控 Text-to-SQL，并在回复首行显式提示“未命中官方语义库，采用物理表探索口径”，绝不把假阳性硬套成官方答案。
  3. **维度越界前置拦截**：核对 `allowed_dimensions` 交集，若用户要求按该汇总表不存在的细粒度属性分组，直接明确告知不支持并引导下钻明细表，杜绝瞎编列名报错。
- **🛡️ 二阶追问防御**：
  - *追问：“如果每次稍微有点模糊就弹窗反问用户，业务方会不会觉得这个 Agent 很烦、不够聪明？”*  
    **回答**：这里有非常清晰的**反问克制策略**！① 如果 Top-8 里只有一个 `certified` 官方认证指标高度吻合，其余只是低置信度或明显别的业务域指标，**直接采用该官方认证指标出数，并在回答底部附一句口径说明（默认采信 + 透明披露，不打断用户）**；② **只有当两个都是 `certified` 核心指标且业务含义真的存在歧义（算错直接误导决策），或者只命中了机器挖掘尚未认证的 `candidate` 指标时，才触发阻塞式反问**；③ 随着同义词飞轮收集用户点选偏好，同一个团队常问的模糊词点过几次转正进 `synonyms` 或团队上下文后，后续就不会再重复反问了。

---

### Q4：`Semantic DSL` 和最终 `SQL` 分别由谁生成？基于 `sqlglot` 自研轻量 AST 编译器如何在语法树层面根治多表 Join 扇出膨胀（Fan-out）与不可加比率指标跨期误算？

- **🎯 面试官考察意图**：检验语义编译器的硬核底层原理——看你是不是真的懂 BI/数仓编译器的 AST 变换，还是只会拼字符串模板。
- **⚡ 30秒高分总纲**：**`Semantic DSL`（仅含指标代号、维度代号、时间与过滤条件的 JSON）由大模型推理填槽生成；最终 `Executable SQL` 100% 由后端基于 `sqlglot` 的确定性代码编译器生成，大模型不写一行 SQL。** 编译器通过“按 `semantic_model` 主键粒度先拆独立预聚合 CTE、再在外层按公共维度对齐关联”根治多表 `1:N` Join 扇出膨胀，并通过“分子分母原子度量先各自聚合再相除”根治不可加比率指标的均值误算。
- **🔍 架构与工程落地细节**：
  1. **防 Fan-out（裂谷陷阱）的 AST 构造法则**：当一次查询同时请求来自多张不同事实表（如订单表、客诉表、评价表）的度量时，编译器识别它们属于独立 `semantic_model`，绝不生成事实表直连 `JOIN`；而是为每个模型单独生成一棵 `SELECT 公共维度, AGG(原子度量) ... GROUP BY 公共维度` 的 CTE 子树（内部仅按需关联 `many_to_one` 维表并前置统一检验全部过滤条件），最后在外层构造公共维度去重骨架 `cte_dim_spine` 并逐一 `LEFT JOIN` 各事实表 CTE（规避 3 表及以上以首表作 `FULL JOIN` 导致维度拆行 Bug），数学上严格等价、零行数膨胀。
  2. **防比率误算与除零保护**：对 `ratio / derived_ratio` 类型指标，编译器永远将分子和分母拆解到底层原子 `measures` 在目标时间/空间粒度先求和，外层统一构造 `numerator_agg * scale / NULLIF(denominator_agg, 0)`，并从语义可加性声明上禁止对比率类指标算 `share_of_total`。
  3. **多方言受控子集与领域插件化**：利用 `sqlglot` 对经过验证的受控 AST 子集与独立方言适配器（如 Doris vs StarRocks 差异化的 `window_funnel` 签名）编译输出 Trino、Spark、Doris、StarRocks 等方言 SQL，并允许挂载像画像 `RoaringBitmap` 交并差这样的领域专属 AST 编译插件。
- **🛡️ 二阶追问防御**：
  - *追问：“半可加指标（Semi-additive Metrics，比如‘月末账户余额’、‘当前在库电池库存量’，在城市维度可相加，但在时间维度上按月看不能把 30 天的库存加起来！）你的 YAML 和编译器怎么处理？”*  
    **回答**：非常经典的数仓建模考点！对于库存、余额、保有量这类**半可加度量（Semi-additive Measures）**，在 YAML 的 `measures` 定义中只需增加 `non_additive_dimension: {name: order_date, window_choice: max}`（或 `first/last`）属性；`sqlglot` 编译器在构造预聚合 CTE 时，一旦检测到该度量带非可加时间维度声明，就会自动在 CTE 内先生成取时间窗口期末快照（如 `WHERE dt = max_dt_in_range` 或 `ROW_NUMBER() OVER (PARTITION BY entity ORDER BY dt DESC) = 1`）的子查询过滤，然后再对城市等可加维度做 `SUM`，完美解决库存累加翻车问题。

---

### Q5：面对存量两万张表、海量历史 SQL 和零散口径文档，冷启动如何用“离线提炼工厂 + 渐进转正”不折腾落地？物理表删改列后如何防静默算错？

- **🎯 面试官考察意图**：考察大规模遗留系统的工程落地可行性与全生命周期数据治理（Data Governance）闭环设计。
- **⚡ 30秒高分总纲**：冷启动不搞“全量表人工大盘点”，而是走 **“二八查询热度漏斗（只抓 Top 15% 高频表）→ `sqlglot` 离线解析历史高频 SQL 抽骨架 + LLM 合成 `candidate` YAML + 自动 `EXPLAIN` 验真 → 线上按提问热度渐进转正 + 新建表 IDE PR 左移”**；日常保鲜则靠 **“监听数据地图 `table changes` 事件 → 内存反向索引定位指标 → 自动跑 `EXPLAIN` 巡检 → 失败秒级置 `sql_template_valid = false` 熔断并推送修复 PR”**。
- **🔍 架构与工程落地细节**：
  1. **把折腾锁死在离线批处理**：历史 SQL 和零散文档只在离线提炼工厂里被消费一次转化为规范 YAML 草稿，且必须通过计算引擎 `EXPLAIN` 语法验证才能入 `candidate` 池，线上运行时链路极其干净轻量。
  2. **增量不欠债、存量按需审**：新表上线由研发 Copilot 顺手生成 YAML 随建表 PR 一起合入；存量候选只对线上真正有人问的热门项推周度转正单，人效最高。
  3. **免重算向量的秒级失效熔断**：物理表删列或改类型时，通过 `table -> metrics` 内存反向索引精准定位受波及的几个指标跑 `EXPLAIN`，报错立即在 ES 中原地更新标量字段 `sql_template_valid = false`（Pre-filter 直接将其屏蔽或提示维护中），绝不发生“表改了还在静默算错数”的生产事故。
- **🛡️ 二阶追问防御**：
  - *追问：“如果上游物理表没有删列也没改字段类型（`EXPLAIN` 语法依然能过），但上游研发悄悄改了某列枚举值的业务含义（比如把乐道从 `'onvo'` 改成了 `'alps'`），`EXPLAIN` 查不出来怎么防？”*  
    **回答**：这属于**数据分布级语义漂移（Data Drift）**，光靠语法 `EXPLAIN` 确实拦不住。我们在治理层配套两道轻量防线：一是 YAML 中声明了 `value_mappings / value_source` 的核心枚举维度，每日离线调度完核心宽表后，数据质量探针顺手跑一条极轻量的 `SELECT DISTINCT brand_code` 分布校验，一旦发现已知核心枚举值基数归零或冒出未知大占比新枚举，立即触发语义层枚举漂移告警；二是在指标结果返回层监控环比突变，异常跌零时自动提示排查枚举映射。

---

### Q6：如何将这套语义层封装为全企业多业务域、多 Agent（BI 问答、画像圈人、研发 IDE Copilot）共享的平台级底座并构建进化飞轮？

- **🎯 面试官考察意图**：考察平台架构师的抽象服务化视野（Platformization & Ecosystem Flywheel），如何让单点技术升级为公司级 AI 数据基建。
- **⚡ 30秒高分总纲**：将语义层剥离出具体 Agent 应用，下沉为独立的 **Semantic Service（统一暴露 MCP Server 与标准 CLI 双接口）**，采用 **“Git 分域多仓/目录自治 + 统一 CI 校验构建 + 共享 ES 原子索引与 `sqlglot` 编译内核”** 的联邦治理架构，并通过收集所有接入 Agent 的“消歧点选、拒识回退 SQL 与人工 Diff 修改”形成全平台共享进化飞轮。
- **🔍 架构与工程落地细节**：
  1. **联邦制资产归属 + 集中式平台引擎**：不同业务域（画像运营域、换电补能域、交易财务域）各自维护自己 Git 目录下的 YAML 文件（由各域数仓 Owner 掌管 PR 审批权，按 `domain` 标签隔离管理）；平台团队统一维护底层的离线提炼工厂、ES 8.x+ 混合索引同步器、`sqlglot` 编译内核以及数据地图权限/变更联动网关。
  2. **极简双原语赋能一切 Agent**：
     - 对 **分析问答 Agent / 画像运营 Copilot**：调用 `search_semantic_catalog` + `execute_semantic_query`，享受零幻觉查数与圈人；
     - 对 **数仓研发 IDE Copilot**：调用 `search_semantic_catalog` 查重防烟囱建表，调用 `compile_semantic_dsl(dry_run=true)` 直接获取标准关联 SQL 模板填入编辑器草稿，并在建表完成时调用 `propose_semantic_yaml_draft` 反哺语义库。
  3. **跨 Agent 飞轮闭环**：所有端上被拒识后回退到物理表并由人类分析师确认跑通的高频探索 SQL，每周自动回流进**离线 YAML 提炼工厂**，提炼出新的 `candidate` 指标反哺回语义库——用的人越多，未覆盖的长尾越少，平台护城河越深。
- **🛡️ 二阶追问防御**：
  - *追问：“多个业务团队共写一套 Git YAML 语义库，如果 A 团队和 B 团队注册了重名或高度相似的指标导致全局检索互相污染怎么办？”*  
    **回答**：通过 **三级命名空间（Namespace / FQN）+ 空间上下文作用域优先（Scoped Retrieval）** 治理：① 物理主键强制采用 `domain.model.metric_name` 三段式全限定名，CI 阶段对同域重名及跨域高相似（向量相似度 > 0.95 且公式不同）自动告警拦截审查；② 在线检索时结合用户当前所在的 `workspace / 业务域角色` 在 ES RRF 中对本域指标做上下文提权（Context Boosting），跨域同名指标同时命中时显式带上 `[财务域]` vs `[履约域]` 标签交给用户消歧，既互通共享又井然有序。
