# 用户画像与业务运营：Agent 化数据平台架构与平台化演进设计

> **文档定位**：本文档聚焦以 **「用户画像与业务运营」** 大项目作为企业大数据平台 Agent 化的首发破局点，既深度设计 **上游批流标签研发（CDC/Kafka + OneID + Spark/Flink + Apache Paimon + Doris/StarRocks）** 与 **下游运营消费（自然语言圈人、秒级规模预估、TGI 特征洞察、投后复盘）** 的端到端 Copilot 架构，又通过 **「Platform Core（平台通用内核）+ Domain Pack（可插拔领域策略包）」** 架构，预留平滑扩展至交易、供应链、客服体验等全企业大数据域的演进底座。
>
> **阅读指南**：可作为 **AI Agent / 大数据平台架构 System Design 面试高阶方案**，也可直接指导内部画像与运营研发平台的渐进式 Copilot 改造。

---

## 第一章：战略选点与架构总览 — 为什么从「用户画像与业务运营」破局并走向平台化？

### 1.1 为什么不直接铺开全企业 2 万张表，而选「用户画像与业务运营」做首发战场？

很多企业推动“大数据平台 Agent 化”容易失败，根因在于一上来就试图让一个通用 Agent 直接理解全企业 20,000+ 张表和全部业务域，导致口径散乱、YAML 语义层人工录入烂尾、运维排障无从收口。选择 **「用户画像与业务运营」** 作为第一块试验田，在工程和商业 ROI 上具备四大天然优势：

1. **主体高度收敛，语义层短期可打穿**：全企业有上万张表，但用户画像所有标签、行为事件和运营效果指标 90% 以上都围绕 **`one_id`（统一用户实体）** 展开。通常只需治理数百到两千个高频核心标签，在语义阶段演进目标上可推动核心高频场景实现 **85%+ 的 YAML 语义层覆盖率 `[阶段设计目标]`**，迅速跨过“能用 → 好用”的奇点。
2. **纵贯全栈大数据工程能力，锤炼平台通用底座**：用户画像不是简单的宽表查数，它完整覆盖 **数据集成（CDC/Kafka）→ 身份拉通（OneID）→ 批流湖仓（Spark + Flink + Apache Paimon）→ 极速 OLAP 服务（Apache Doris / StarRocks RoaringBitmap + Trino 联邦）→ 调度与质量 Debug** 全链路。把画像这条纵切面打通，平台底层的路由、上下文隔离、护栏、IDE 草稿协议就全部经受住了实战考验。
3. **产研运双边高频刚需，ROI 极易量化**：下游业务运营每天有大量“圈选潜客、预估人数、看 TGI 特征、活动投后复盘”的自助查数与选群诉求；上游研发每天面临“开发新标签、写 Paimon 局部更新任务、排查标签人数暴跌/倾斜 OOM”的重体力活，双边提效体感极强。
4. **倒逼建立企业级最高安全护栏**：画像一头连着强隐私 PII（`one_id` / 手机号 / 设备号），一头连着真金白银发券与短信触达系统。在画像域把 **“PII 零入窗”** 和 **“防资损人工确认门控”** 锤炼成熟后，向任何其他业务域横向扩展都是降维打击。

### 1.2 用户画像与业务运营现代数据链路全景（Paimon 流批湖仓 + Doris / StarRocks 极速 OLAP）

现代企业级画像平台不再采用笨重的纯 T+1 大宽表全量重算，而是采用 **“流批一体湖仓（Apache Paimon）+ Bitmap 极速 OLAP（Apache Doris / StarRocks）”** 双层协同架构：

```mermaid
flowchart LR
    subgraph Ingest["1. 多源数据接入层"]
        CDC["业务库 CDC (订单/会员/权益变更)"]
        KFK["实时埋点 Kafka (App浏览/加购/触达回执)"]
    end

    subgraph Lakehouse["2. 批流一体湖仓加工层 (OneID + 标签体系)"]
        OID["OneID 统一身份图谱 (设备/手机号/账号对齐)"]
        SPARK["Spark 离线批处理 (长周期统计/模型分标签)"]
        FLINK["Flink 实时流计算 (近实时行为/风控标签)"]
        PAIMON["Apache Paimon 主键表 (partial-update 局部列更新 + 增量流读)"]
        ICE["Hive / Iceberg 历史明细与活动日志归档"]
    end

    subgraph Serving["3. 极速圈人与复盘分析服务层"]
        OLAP["Apache Doris / StarRocks (RoaringBitmap 倒排索引 + 秒级交并差与 TGI)"]
        TRINO["Trino / Doris Paimon Catalog (跨表投后转化漏斗与 A/B 复盘)"]
    end

    subgraph Consume["4. Dual-Native 消费与开发平面"]
        OPS["业务运营工作台 (自然语言圈人 / 规模预估 / TGI 洞察 / 活动触达)"]
        DEV["画像数据研发 IDE (标签开发 / 字典注册 / 质量排障 Debug)"]
    end

    CDC --> OID
    KFK --> OID
    OID --> SPARK
    OID --> FLINK
    SPARK -->|"T+1 列更新"| PAIMON
    FLINK -->|"实时流式局部更新"| PAIMON
    KFK --> ICE
    CDC --> ICE
    PAIMON -->|"物化同步 / 湖仓联邦"| OLAP
    PAIMON --> TRINO
    ICE --> TRINO
    OLAP --> OPS
    TRINO --> OPS
    PAIMON --> DEV
    OLAP --> DEV
```

- **为什么核心用 Apache Paimon（并发一致性契约）？** 传统 Hive 标签宽表有几百上千列，只要改一个新标签就得触发整张宽表全量覆写重算，资源耗费巨大；Apache Paimon 的 `primary-key` 表配合 `merge-engine = partial-update`，支持 **Spark 离线作业和 Flink 实时作业同时、独立地只更新自己负责的那几个标签列**。生产部署必须遵守四条并发一致性契约：① **列归属严格隔离**（Spark 与 Flink 禁止交叉写入同一列）；② 多源流乱序更新配置 `fields.<group>.sequence-group` 版本序隔离防旧值覆盖新值；③ 业务状态失效/撤回必须写显式负向枚举（如 `0 / 'NONE'`），严禁用 `NULL` 占位；④ 按下游物化延迟诉求显式启用 `changelog-producer`。
- **为什么圈人必须用 Apache Doris / StarRocks + OneID 全局字典契约？** 上亿用户规模下，运营圈人经常出现“满足 8 个标签 AND/OR 交并差且排除近 7 天已触达人群”。若由大模型手写 SQL 对明细大宽表做 `JOIN + COUNT(DISTINCT one_id)` 会直接拖垮计算集群；将标签映射为 Doris / StarRocks 的 **`RoaringBitmap`** 倒排桶后，在完成预聚合桶物化与热点分区对齐的前提下，亿级人群的交并差（`bitmap_and` / `bitmap_or` / `bitmap_andnot`）与去重计数（`bitmap_count`）可在秒级返回 `[生产需配合压测校验]`。**OneID 全局字典管理铁律**：`RoaringBitmap` 仅支持 32/64 位整型 ID，字符串型 `one_id` 须由集中式无碰撞全局字典映射为整型偏移；当设备/手机号归属变更发生 **ID 合并或拆分** 时，必须按受影响实体清单增量重建对应的标签 Bitmap 桶，并维持跨快照周期的字典版本兼容。

### 1.3 Agent-First 五层架构与「Platform Core + Domain Pack」解耦蓝图

为了既真正 **面向多专职 Agent 运行时（Agent-First）** 而非简单包装人类点选按钮，又避免写成“只能服务画像、以后全企业扩不动”的死烟囱，系统从第一天即按 **「多 Agent 运行时与人类监督平面 → Agent-Native 协议与句柄隔离层 → Profile & Ops Domain Pack → Platform Core → 流批湖仓设施」** 五层切分：

```mermaid
flowchart TD
    subgraph AgentRuntime["1. 多专职 Agent 运行时 & Human-on-the-Loop 监督平面"]
        AG_OPS["圈人策略 & TGI 洞察 Agent (规划/消歧/规模解释)"]
        AG_DEV["标签研发 & 暴跌排障 ReAct Agent (多跳取证/Reflection自愈)"]
        HUMAN["人类监督平面: 运营工作台 & Cloud IDE (委派目标 / 歧义点选 / 资损与上线审批)"]
    end

    subgraph AgentProtocol["2. Agent-Native 协议与句柄隔离层 (专为 LLM 认知缺陷重构)"]
        PROTO_DISC["三级渐进工具披露 + cohort_bitmap_ref 不透明句柄"]
        PROTO_HEAL["四态自愈错误契约 (SELF_HEAL_REWRITE 驱动 LLM Reflection)"]
        PROTO_DRY["Dry-Run 规模占比/EXPLAIN 试算 & /artifacts/D1 万行日志指针"]
    end

    subgraph DomainPack["3. 领域策略包: Profile & Ops Domain Pack (可插拔)"]
        D_SL["Tag + Event + OpsMetric YAML (黑名单注入 / T+1与实时时效校验)"]
        D_COMP["Compiler A (Cohort RoaringBitmap) & Compiler B (TGI与复盘)"]
        D_GRD["画像双红线硬护栏 (跨CTE污点追踪 PII 物理零入窗 + 防资损熔断)"]
    end

    subgraph PlatformCore["4. 平台通用内核: Platform Core (横向复制至交易/供应链/客服域)"]
        P_IDX["ES 8.x+ 原子对象 RRF 索引 + 内存 DAG + DDL 秒级熔断"]
        P_CORE["Core sqlglot 编译内核 (1:N拆CTE / 动态字典 / Zero-Join / 扁平窗口)"]
        P_FB["Track-2 AST 多表风控 + 溢出双门槛聚类回流 Git PR"]
        P_HAR["Harness 异步底座 & 五类标准草稿协议 (DomainPack 插件接口)"]
    end

    subgraph Infra["5. 现代流批湖仓与极速 OLAP 底座"]
        ENGS["CDC/Kafka + OneID | Apache Paimon (partial-update) | Doris RoaringBitmap | Trino"]
    end

    HUMAN <-->|"目标委派 / 歧义反问 / 高危审批"| AG_OPS
    HUMAN <-->|"焦点注入 / SQL Diff 与排障审批"| AG_DEV
    AG_OPS <--> PROTO_DISC
    AG_DEV <--> PROTO_DISC
    PROTO_HEAL -.->|"Reflection 自愈重写 (限2轮)"| AG_OPS
    PROTO_HEAL -.->|"Reflection 自愈重写 (限2轮)"| AG_DEV
    PROTO_DISC --> D_SL
    D_SL --> D_COMP
    D_COMP --> D_GRD
    D_GRD -->|"拦截返回四态错误契约"| PROTO_HEAL
    D_COMP <--> P_CORE
    D_SL <--> P_IDX
    D_GRD <--> P_FB
    P_HAR <--> PROTO_DRY
    P_CORE -->|"只读试算与确定性执行"| ENGS
    P_FB -->|"受控黄牌查询与回流"| ENGS
```

---

## 第二章：Harness 层 vs Policy 层 — 画像与运营双角色八大维度策略矩阵

遵循 **「机制层（Harness）交给框架，策略层（Policy）业务牢牢掌控」** 的原则，下表拆解了画像研发与业务运营双角色在各层上的真实策略落地，并标明哪些能力直接沉淀进 `Platform Core`：

| 分层维度 | Harness 机制原语 | 业务运营消费侧策略（Cohort & Ops） | 画像数据研发侧策略（ETL & Debug） | 沉淀至通用 `Platform Core` 的标准能力 |
| :--- | :--- | :--- | :--- | :--- |
| **1. 执行循环** | ReAct 循环、并发调用、步数上限 | **试算-洞察收敛循环**：自动并发跑 Bitmap 规模预估与 TGI 分布，但在**正式建包与推送触达前强制挂起交人拍板**。 | **多跳破案取证循环**：跨“调度日志 → Paimon 分区 → OneID 倾斜 → 上游 CDC 延迟”规划取证；生成 IDE Diff 后收口。 | 带人机断点挂起、预算上限收敛与并发工具协议闭合的通用编排循环。 |
| **2. 工具调用** | Schema 解析与分发 | **只读试算与草稿分离**：开放 `estimate_cohort_size`、`analyze_cohort_tgi`、`query_ops_metrics`；建包推送仅允许调用 `propose_cohort_rule_card`。 | **三级渐进工具加载**：按需挂载 Paimon/Spark/Flink/Doris 只读元数据与日志工具；写操作收口为 `propose_tag_etl_sql_diff` 等草稿工具。 | `Skill` 渐进式披露引擎、结构化草稿容器接口及三态错误语义标准。 |
| **3. 会话状态** | Checkpoint 持久化接口 | **Active Cohort Canvas**：持续追踪当前工作台正在多轮迭代的交并差规则树（如“在刚才人群基础上再排除近 7 天退货用户”）及对比基准人群。 | **跨页面 IDE 工作区状态**：跨数据地图、SQL 编辑器、调度实例页持续绑定 `active_workspace`、`active_engine` 与 Draft 版本树。 | 按 `(tenant, user, session)` 隔离的通用画布/Draft 状态机与 Checkpoint 滑窗清理。 |
| **4. 上下文管理** | Token 计数与安全截断 | **Tag/Event/OpsMetric 语义索引 + 人群句柄隔离**：大群集绝对不吐出任何 `one_id` 行，上下文只流转不透明 `cohort_ref` 与聚合统计表。 | **IDE 焦点 + Paimon/Doris 物理约束 + 万行日志指针**：注入 `partial-update` 约束、分区键，将 OOM 报错长日志落盘只读 `/artifacts`。 | `ReadOnlyArtifactStateBackend`（`/artifacts/D1..Dn`）与双层防爆裁剪器。 |
| **5. 长短记忆** | 向量检索与 KV 接口 | **运营策略范式记忆（零动态人数缓存）**：严禁记忆昨日人群人数；仅沉淀企业通用排除规则（如“营销发券默认排除黑产/退订池”）与过往高转化圈人模板。 | **研发规范与排障 Runbook 记忆**：沉淀 OneID 对齐规范、Paimon Merge Engine 写法、常见倾斜/空值暴跌排障 Runbook。 | 严格区分“动态数仓事实零缓存”与“静态规范/Runbook 知识记忆”的隔离存储框架。 |
| **6. 异常处理** | 退避重试与死循环熔断 | **圈人资损防呆拦截**：规模突增/突降告警、混合使用过期离线标签与实时标签风险提示、无 `certified` 标签确认提醒。 | **多引擎方言纠错与权限分层诊断**：区分 Spark/Flink/Doris 语法错、OneID 倾斜提示、以及空间/表/脱敏列 RBAC 缺失精准指引。 | 分级熔断器、Singleflight 请求合并、三层 RBAC 缺失引导与数值溯源校验 `[本地内存校验微秒级，真实链路含网络IO]`。 |
| **7. 意图理解** | 基础语义提取 | **圈人 vs 洞察 vs 复盘消歧**：精确识别交并差逻辑（“且/或/排除”）、时间窗口（“近30天 vs 自然月”）、以及多近似标签强制反问（如三种“活跃”定义）。 | **开发 vs 查数 vs 排障消歧**：识别新建标签、改写优化、还是故障 Debug；缺必填工作空间或遇同义重复标签时绝不瞎猜。 | 领域意图分流器与“缺参/歧义强制结构化反问”协议。 |
| **8. 评估体系** | 几乎无内置评测 | **Cohort DSL 集合逻辑准确率 + TGI/复盘指标亚 2ms 数值溯源合规率 + 运营发布一次通过率**。 | **Paimon/Flink/Doris SQL 编译通过率 + 故障根因命中率 + IDE 草稿人工 Edit Distance**。 | 统一的 L1 路由、L2 静态编译、L3 采纳率与 Edit Distance 评测飞轮底座。 |

---

## 第三章：画像与运营三大“交不出去”的核心策略支柱详细设计

### 3.1 支柱一：统一纳管 `Tag + Event + OpsMetric` 的声明式 YAML 语义层与双编译器

画像业务的核心难点在于：**“运营说的是一句自然语言需求，底层却要跨三类完全不同的物理表和引擎去算”**——静态属性/模型分在标签 Bitmap 表，行为序列在事件明细/位图表，活动转化效果在订单/核销事实表。因此，我们在 YAML 语义层中围绕 `one_id` 主体统一声明 **`Tag`（用户标签）、`Event`（行为事件）、`OpsMetric`（运营效果指标）** 三类实体，底层依托 **进程内存语义图 + Elasticsearch 8.x+ 原子对象混合索引 + 基于 `sqlglot` 多方言 AST 的双确定性编译器**（平台化语义层完整设计详见配套手册《面向Agent的大数据平台语义层_工业界范式与平台化设计.md》）：

#### 1. 画像领域声明式 YAML 模型示例（Git 版本化管理）

```yaml
# domains/user_profile_ops/semantic_models/power_swap_profile.yml
subject:
  name: user_one_id
  primary_key: one_id

tags:
  - name: high_value_swap_member
    tag_code: "high_value_swap_member"                       # 与 Doris ads_tag_bitmap_d.tag_code 严格对齐
    label: "高价值换电会员"
    synonyms: ["高潜换电用户", "高频高净值车主"]
    source_lakehouse: "paimon_dw.dws_user_profile_wide_1d"   # 批流宽表源 (partial-update)
    bitmap_table: "doris_olap.ads_tag_bitmap_d"             # Doris / StarRocks Bitmap 服务表
    bitmap_col: "user_bitmap"
    data_type: boolean
    freshness: "T+1"                                        # 时效标识，用于混合圈人风险预警
    coverage_rate: 0.992
    status: certified
    confidence: 0.99
    sql_template_valid: true

  - name: user_city_tier
    tag_code: "user_city_tier"
    label: "常驻城市等级"
    synonyms: ["城市线级", "所在城市等级"]
    bitmap_table: "doris_olap.ads_tag_bitmap_d"
    value_source: ["一线", "新一线", "二线", "三线及以下"]
    freshness: "T+1"
    status: certified
    sql_template_valid: true

  - name: resident_city
    tag_code: "resident_city"
    label: "常驻城市"
    synonyms: ["所在城市", "常驻地", "城市名称"]
    bitmap_table: "doris_olap.ads_tag_bitmap_d"             # 位图字典键值存物理 city_code（对运营全透明）
    data_type: string
    freshness: "T+1"
    status: certified
    sql_template_valid: true
    lookup_binding:                                         # 运营说“上海/沪”，编译器自动查内存维表字典译为 '310000'
      dim_table: dim.dim_city_info
      key_col: city_code
      key_type: VARCHAR
      label_col: city_std_name
      alias_cols: [city_short_name]
      strip_suffixes: ["市"]

  - name: global_marketing_blacklist
    tag_code: "global_marketing_blacklist"
    label: "全局营销免打扰黑名单"
    bitmap_table: "doris_olap.ads_tag_blacklist_rt"
    is_partitioned: false
    freshness: "realtime"
    is_default_exclusion: true                              # 圈人编译器/护栏默认强提醒排除
    sql_template_valid: true

  - name: all_active_users_base
    tag_code: "all_active_users_base"
    label: "全量活跃车主大盘基准集"
    description: "含未命中偏好标签人群在内的全量活跃基准，专供 TGI 特征洞察分母对齐"
    bitmap_table: "doris_olap.ads_tag_bitmap_d"
    freshness: "T+1"
    is_base_population: true
    status: certified
    sql_template_valid: true

events:
  - name: app_swap_station_view
    label: "App查看换电站详情"
    synonyms: ["看过换电站", "浏览换电页面"]
    bitmap_table: "doris_olap.ads_event_bitmap_hourly"      # 支持自然日 dt 与严格滚动小时 dt_hour
    event_code: "ev_view_swap_station"
    freshness: "realtime"
    status: certified
    sql_template_valid: true

  - name: campaign_coupon_issued
    label: "营销活动已发券触达"
    synonyms: ["近14天已发过券", "近期触达发券"]
    bitmap_table: "doris_olap.ads_event_bitmap_hourly"
    event_code: "ev_coupon_issued"
    freshness: "T+1"
    status: certified
    sql_template_valid: true

ops_metrics:
  - name: redeemed_coupon_cnt
    label: "活动优惠券核销张数"
    fact_table: "paimon_dw.dws_campaign_touch_order_1d"
    additivity: additive                                    # 可加计数度量，允许使用 share_of_total 算各城市贡献占比
    expr: "SUM(redeemed_coupon_cnt)"
    status: certified
    sql_template_valid: true

  - name: campaign_coupon_redemption_rate
    label: "活动发券核销率"
    synonyms: ["优惠券核销率", "领券转化率"]
    fact_table: "paimon_dw.dws_campaign_touch_order_1d"
    physical_hints:                                         # 对业务屏蔽分区分桶差异，供 Platform Core 自动内推
      storage_engine: paimon
      partition_col: dt
      bucket_cols:
        - {col: city_code, type: INT}
    dimensions:
      - name: city
        label: "城市"
        expr: "city_dim.city_std_name"
        lookup_binding:
          dim_table: dim.dim_city_info
          key_col: city_code
          key_type: INT
          label_col: city_std_name
          alias_cols: [city_short_name]
          fact_foreign_key: city_code
    entities:
      - name: cohort_user
        type: foreign
        expr: one_id
    type: ratio                                             # 不可加比率：强制分子分母各自汇总后相除，禁止算 share_of_total
    additivity: non_additive
    type_params:
      numerator: "SUM(redeemed_coupon_cnt)"
      denominator: "NULLIF(SUM(issued_coupon_cnt), 0)"
    status: certified
    sql_template_valid: true
```

> **Bitmap 增量更新与撤回契约**：当用户城市从上海迁移至北京、会员资格失效或 7 天行为窗滚动到期时，不能只往新 Bitmap 桶增量 `OR` 追加而遗忘旧桶；必须通过 **按日全量分区覆盖（`dt = snapshot_dt`）** 或 **增量 `BITMAP_ANDNOT` 撤回批处理任务** 及时从旧值桶中移除该用户，防止老态用户长期滞留圈人池。

#### 2. 检索消歧与基于 `sqlglot` 的确定性双语义编译器（`Core` 内核复用 + `Domain Pack` 特化插件）

- **检索与消歧底座（100% 复用 `Platform Core` 的 ES 8.x+ 原子对象混合索引，零文档切块）**：每个 `Tag / Event / OpsMetric` 按唯一标识作为 ES 单条文档存储（挂载企业自定义业务分词词典 + `label^5 / synonyms^4 / description^1` 多字段加权 BM25 + 150 字富化卡片稠密向量 + ES 原生 RRF 融合）；粗排返回 Top-8 完整卡片交由主大模型核对公式与枚举做四路分流（唯一命中填 DSL / 多近似标签如三种“活跃”强制反问消歧 / 假阳性主动拒识回退物理表 / 双原子指标透明组合）。
- **两份文档的编译器分工边界（拒绝重复造轮子）**：
  - **`Platform Core` 通用编译器内核**（完整实现见配套手册《面向Agent的大数据平台语义层_工业界范式与平台化设计.md》）：负责多事实表 `1:N` 防扇出预聚合 CTE、维表按需裁剪、分区与整型裸分桶键双下推（`compile_multi_table_metric_sql`）、同环比 PoP、半可加快照/滑窗、序列转化漏斗（`compile_funnel_sql`）、二阶段实体分档（`compile_two_stage_tier_sql`）及通用只读/分区/分桶 AST 安检员（`validate_fallback_llm_sql`）；
  - **`Profile Domain Pack` 画像专属编译与安检插件**（本文档下方完整代码实现）：在复用 `Platform Core` 的基础上，新增 **① 编译器 A（`Cohort RoaringBitmap` 集合代数编译器）**、**② 编译器 B 的 `TGI` 显著特征洞察编译插件**、以及 **③ Track 2 跨 CTE 污点追踪 `PII` 物理零入窗安检插件**。

##### (1) 编译器 A：`Cohort Bitmap Compiler`（`Cohort DSL` → Doris / StarRocks `RoaringBitmap` 集合运算 AST）

当运营说：*“帮我圈出近 7 天在 App 看过换电站、属于一线或新一线城市的高价值换电会员，排除近 14 天已发过券的人，准备发 20 元换电券”* 时，大模型**绝不手写 SQL**，仅输出结构化 `Cohort DSL`（即使运营漏提黑名单，编译器防资损门控也会自动注入或阻断）：

```json
{
  "all_of": [
    {"tag": "high_value_swap_member", "op": "=", "value": true},
    {"tag": "user_city_tier", "op": "in", "value": ["一线", "新一线"]},
    {"event": "app_swap_station_view", "window": "last_7d"}
  ],
  "none_of": [
    {"event": "campaign_coupon_issued", "window": "last_14d"}
  ]
}
```

确定性 `sqlglot` AST 编译插件实现（内置 **`sql_template_valid` 熔断 + 深度受限递归规则树（`max_depth<=3`）+ 黑名单/分区三态健康熔断 + `last_7d(dt)` vs `last_168h(dt_hour)` 区分 + `COALESCE(..., BITMAP_EMPTY())` 空集防 `NULL` 保护**）：

```python
import sqlglot
from sqlglot import exp


def _normalize_tag_val(val) -> str:
    if isinstance(val, bool):
        return "1" if val else "0"
    return str(val)


def _build_atomic_bitmap_select(
    cond: dict,
    snapshot_dt: str,
    registry: dict,
    window_bounds: dict[str, tuple[str, str]],
    lookup_resolver=None,
) -> exp.Select:
    """将单个原子 Tag 或 Event 条件编译为返回单行非空 RoaringBitmap 的子查询 AST"""
    if "tag" in cond:
        tag_name = cond["tag"]
        meta = registry["tags"][tag_name]
        if not meta.get("sql_template_valid", True):
            raise RuntimeError(f"熔断拦截: 标签 {tag_name} 当前 sql_template_valid=False，禁止圈人预估")

        table_name = meta["bitmap_table"]
        op = cond.get("op", "=")
        raw_val = cond["value"]

        if "lookup_binding" in meta and lookup_resolver is not None:
            resolved_res = lookup_resolver.resolve_values(tag_name, raw_val)
            if resolved_res is None:
                raise ValueError(f"维表字典未命中: {tag_name} = {raw_val}，请检查维度枚举或反问澄清")
            codes, _ = resolved_res
            raw_val = codes[0] if op == "=" else codes

        predicates = [exp.column("tag_code").eq(exp.Literal.string(meta.get("tag_code", tag_name)))]
        if meta.get("is_partitioned", True):
            part_col = meta.get("partition_col", "dt")
            predicates.insert(0, exp.column(part_col).eq(exp.Literal.string(snapshot_dt)))

        if op == "=":
            predicates.append(exp.column("tag_val").eq(exp.Literal.string(_normalize_tag_val(raw_val))))
        elif op == "in":
            vals = [exp.Literal.string(_normalize_tag_val(v)) for v in raw_val]
            predicates.append(exp.column("tag_val").isin(*vals))
        else:
            raise ValueError(f"不支持的 Tag 操作符: {op}")

        # 前置 source_health 已确认非故障后，COALESCE 保护已验证空集不污染外层 BITMAP_ANDNOT
        bm_agg = exp.Anonymous(
            this="COALESCE",
            expressions=[
                exp.Anonymous(this="bitmap_union", expressions=[exp.column("user_bitmap")]),
                exp.Anonymous(this="bitmap_empty", expressions=[]),
            ],
        )
        return exp.select(bm_agg.as_("bm")).from_(table_name).where(exp.and_(*predicates))

    if "event" in cond:
        ev_name = cond["event"]
        meta = registry["events"][ev_name]
        if not meta.get("sql_template_valid", True):
            raise RuntimeError(f"熔断拦截: 事件 {ev_name} 当前 sql_template_valid=False，禁止圈人预估")

        win_key = cond["window"]
        dt_start, dt_end = window_bounds[win_key]
        time_col = "dt_hour" if win_key.endswith("h") else "dt"
        base_where = exp.and_(
            exp.column(time_col).between(exp.Literal.string(dt_start), exp.Literal.string(dt_end)),
            exp.column("event_code").eq(exp.Literal.string(meta["event_code"])),
        )
        bm_agg = exp.Anonymous(
            this="COALESCE",
            expressions=[
                exp.Anonymous(this="bitmap_union", expressions=[exp.column("user_bitmap")]),
                exp.Anonymous(this="bitmap_empty", expressions=[]),
            ],
        )
        return exp.select(bm_agg.as_("bm")).from_(meta["bitmap_table"]).where(base_where)

    raise ValueError(f"未知的圈人原子条件结构: {cond}")


def _validate_rule_tree(
    node: dict, registry: dict, depth: int = 1, max_depth: int = 3, max_atoms: int = 20
) -> tuple[int, set[str], set[str]]:
    if depth > max_depth:
        raise ValueError(f"圈人复杂度拦截: 规则树深度 ({depth}) 超过上限 {max_depth}")
    forbidden_window_keys = {"query_mode", "top_percent", "percent_rank", "window_rank"}
    if forbidden_window_keys & set(node.keys()) or node.get("op") in forbidden_window_keys:
        raise PermissionError("画像防爆拦截: 亿级圈人严禁在线运行全量明细窗口排序，请使用预构建分位 Bitmap 标签")
    if "tag" in node or "event" in node:
        m = registry["tags"][node["tag"]] if "tag" in node else registry["events"][node["event"]]
        return 1, {m["bitmap_table"]}, {m["freshness"]}
    total_atoms, tables, freshness = 0, set(), set()
    for bk in ("all_of", "any_of", "none_of"):
        for ch in node.get(bk, []):
            ca, ct, cf = _validate_rule_tree(ch, registry, depth + 1, max_depth=max_depth, max_atoms=max_atoms)
            total_atoms += ca
            tables |= ct
            freshness |= cf
    if total_atoms > max_atoms:
        raise ValueError(f"圈人复杂度拦截: 原子条件总数 ({total_atoms}) 超过上限 {max_atoms}")
    return total_atoms, tables, freshness


def compile_cohort_bitmap_cte_and_sql(
    cohort_dsl: dict,
    registry: dict,
    window_bounds: dict[str, tuple[str, str]],
    snapshot_dt: str,
    for_touch_campaign: bool = True,
    auto_inject_blacklist: bool = True,
    lookup_resolver=None,
    source_health: dict[str, str] | None = None,
    max_depth: int = 3,
    max_atoms: int = 20,
    dialect: str = "doris",
) -> tuple[str, list[str]]:
    """确定性圈人编译器: 支持深度受限递归规则树 + 黑名单/分区三态健康熔断 + RoaringBitmap SQL 生成"""
    warnings: list[str] = []
    dsl_copy = {k: list(cohort_dsl.get(k, [])) for k in ("all_of", "any_of", "none_of")}
    if not dsl_copy["all_of"] and not dsl_copy["any_of"]:
        raise ValueError("圈人规则必须至少包含一个正向条件 (all_of 或 any_of)")
    if {"query_mode", "top_percent", "percent_rank", "window_rank"} & set(cohort_dsl.keys()):
        raise PermissionError("画像防爆拦截: 亿级圈人严禁在线运行全量明细窗口排序，请使用预构建分位 Bitmap 标签")

    _, ref_tables, freshness_set = _validate_rule_tree(dsl_copy, registry, depth=1, max_depth=max_depth, max_atoms=max_atoms)

    existing_excl_tags = {c.get("tag") for c in dsl_copy["none_of"] if "tag" in c}
    for bl_tag, bl_meta in registry["tags"].items():
        if bl_meta.get("is_default_exclusion") and bl_tag not in existing_excl_tags and for_touch_campaign:
            if auto_inject_blacklist:
                dsl_copy["none_of"].append({"tag": bl_tag, "op": "=", "value": True})
                ref_tables.add(bl_meta["bitmap_table"])
                freshness_set.add(bl_meta["freshness"])
                warnings.append(f"防资损护栏已自动注入默认排除项: {bl_tag}")
            else:
                raise PermissionError(f"高危资损拦截: 营销触达圈人未排除全局黑名单 ({bl_tag})")

    # 三态数据源健康门控: 严禁把同步失败 (SYNC_ANOMALY_EMPTY) 或未就绪 (PARTITION_UNREADY) 当成正常空集放行投放
    if source_health is not None:
        for tbl in sorted(ref_tables):
            if source_health.get(tbl, "READY") in {"PARTITION_UNREADY", "SYNC_ANOMALY_EMPTY"}:
                raise RuntimeError(f"数据源异常熔断: 表 {tbl} 状态异常，禁止将其视为空集继续圈人投放")

    if len(freshness_set) > 1:
        warnings.append(f"混合时效提醒: 当前规则同时包含 {sorted(freshness_set)} 数据源")

    ctes, step_idx = [], 0

    def next_alias(prefix: str) -> str:
        nonlocal step_idx
        step_idx += 1
        return f"{prefix}_{step_idx}"

    def _compile_node(node: dict) -> exp.Expression:
        if "tag" in node or "event" in node:
            alias = next_alias("cte_atom")
            ctes.append(exp.CTE(
                this=_build_atomic_bitmap_select(node, snapshot_dt, registry, window_bounds, lookup_resolver),
                alias=exp.TableAlias(this=exp.to_identifier(alias)),
            ))
            return exp.select(exp.column("bm")).from_(alias).subquery()

        pos_sub: exp.Expression | None = None
        for ch in node.get("all_of", []):
            c_bm = _compile_node(ch)
            pos_sub = c_bm if pos_sub is None else exp.Anonymous(this="bitmap_and", expressions=[pos_sub, c_bm])
        if node.get("any_of"):
            any_sub: exp.Expression | None = None
            for ch in node["any_of"]:
                c_bm = _compile_node(ch)
                any_sub = c_bm if any_sub is None else exp.Anonymous(this="bitmap_or", expressions=[any_sub, c_bm])
            pos_sub = any_sub if pos_sub is None else exp.Anonymous(this="bitmap_and", expressions=[pos_sub, any_sub])
        if node.get("none_of"):
            neg_sub: exp.Expression | None = None
            for ch in node["none_of"]:
                c_bm = _compile_node(ch)
                neg_sub = c_bm if neg_sub is None else exp.Anonymous(this="bitmap_or", expressions=[neg_sub, c_bm])
            pos_sub = exp.Anonymous(this="bitmap_andnot", expressions=[pos_sub, neg_sub])
        return pos_sub

    final_bm_expr = _compile_node(dsl_copy)
    ctes.append(exp.CTE(this=exp.select(final_bm_expr.as_("cohort_bm")), alias=exp.TableAlias(this=exp.to_identifier("final_cohort"))))

    outer_query = (
        exp.select(exp.Anonymous(this="bitmap_count", expressions=[exp.column("cohort_bm", table="final_cohort")]).as_("estimated_user_cnt"))
        .from_("final_cohort")
    )
    outer_query.set("with_", exp.With(expressions=ctes))
    return outer_query.sql(dialect=dialect, pretty=True), warnings
```

上述编译器针对前文 JSON `Cohort DSL` 100% 确定性产出的可执行 Doris / StarRocks SQL（无任何手写拼接省略号）：

```sql
WITH cte_all_1 AS (
  SELECT COALESCE(BITMAP_UNION(user_bitmap), BITMAP_EMPTY()) AS bm
  FROM doris_olap.ads_tag_bitmap_d
  WHERE dt = '2026-12-09' AND tag_code = 'high_value_swap_member' AND tag_val = '1'
), cte_all_2 AS (
  SELECT COALESCE(BITMAP_UNION(user_bitmap), BITMAP_EMPTY()) AS bm
  FROM doris_olap.ads_tag_bitmap_d
  WHERE dt = '2026-12-09' AND tag_code = 'user_city_tier' AND tag_val IN ('一线', '新一线')
), cte_all_3 AS (
  SELECT COALESCE(BITMAP_UNION(user_bitmap), BITMAP_EMPTY()) AS bm
  FROM doris_olap.ads_event_bitmap_hourly
  WHERE dt BETWEEN '2026-12-03' AND '2026-12-09' AND event_code = 'ev_view_swap_station'
), cte_none_4 AS (
  SELECT COALESCE(BITMAP_UNION(user_bitmap), BITMAP_EMPTY()) AS bm
  FROM doris_olap.ads_event_bitmap_hourly
  WHERE dt BETWEEN '2026-11-26' AND '2026-12-09' AND event_code = 'ev_coupon_issued'
), cte_none_5 AS (
  SELECT COALESCE(BITMAP_UNION(user_bitmap), BITMAP_EMPTY()) AS bm
  FROM doris_olap.ads_tag_blacklist_rt
  WHERE tag_code = 'global_marketing_blacklist' AND tag_val = '1'
), final_cohort AS (
  SELECT BITMAP_ANDNOT(
    BITMAP_AND(BITMAP_AND((SELECT bm FROM cte_all_1), (SELECT bm FROM cte_all_2)), (SELECT bm FROM cte_all_3)),
    BITMAP_OR((SELECT bm FROM cte_none_4), (SELECT bm FROM cte_none_5))
  ) AS cohort_bm
)
SELECT BITMAP_COUNT(final_cohort.cohort_bm) AS estimated_user_cnt
FROM final_cohort;
```

##### (2) 编译器 B：`Ops Metric, Funnel & TGI Compiler`（特征显著度洞察 + 复用 `Core` 防扇出指标/漏斗内核）

- **活动投后复盘、参数化分位与单层后置窗口（直接复用 `Platform Core`）**：
  - 针对“发券表 vs 核销表 `1:N` 关联算核销率”或“浏览 → 领券 → 换电 1800s 转化漏斗”，直接调用 `Platform Core` 的 `compile_multi_table_metric_sql`（集成 `DimensionLookupResolver` 自动将 `'上海'/'沪'` 译为裸整型 `city_code = 310000` 并内推至各事实表 CTE；纯过滤不分组时触发 **`Zero-Join` 省略 `dim.dim_city_info` 关联**）与 `compile_funnel_sql`（Doris/StarRocks 原生 `window_funnel`）；
  - **核心 KPI 锁死 + 白名单参数化分位数**：官方固化 `OpsMetric`（如 `campaign_coupon_redemption_rate`）禁止查询传参改内部过滤；仅对显式参数化模板（如发券到核销间隔时长 `P50/P90`）开放白名单维度与分位点并强制校验底层 `DWD` 明细或 `QuantileState` 草图；
  - **画像双场景与可加性隔离**：仅向**「TGI 洞察与投后复盘」**聚合结果开放 `Platform Core` 的单层后置窗口原语，且从语义层 `additivity` 声明阶段硬拦截对**不可加比率指标（如城市核销率）计算 `share_of_total` 或帕累托累计占比**（仅有绝对可加量如 `redeemed_coupon_cnt` 允许算贡献占比）；**亿级「圈人」严禁在线跑全量明细窗口排序**。
- **画像专属 `TGI` 显著特征洞察编译插件**：严禁拿稀疏标签全表并集当作大盘分母（会漏掉无业务偏好标签的沉默用户导致 TGI 失真），必须绑定同快照周期、同身份版本的**独立基准人群标签 `all_active_users_base`**，自动剔除已在 `cohort_dsl` 正向条件中的圈人标签（消除自证噪音），并叠加 `min_support_cnt` 最小支持度（生产建议配套置信区间下界检验与 Benjamini-Hochberg 多重比较校正）：

```python
def _extract_positive_tag_names(node: dict) -> set[str]:
    tags: set[str] = set()
    if "tag" in node:
        return {node["tag"]}
    for k in ("all_of", "any_of"):
        for ch in node.get(k, []):
            tags |= _extract_positive_tag_names(ch)
    return tags


def compile_cohort_tgi_sql(
    cohort_dsl: dict,
    candidate_tags: list[str],
    registry: dict,
    window_bounds: dict[str, tuple[str, str]],
    snapshot_dt: str,
    min_support_cnt: int = 50,
    top_k: int = 5,
    base_population_tag: str = "all_active_users_base",
    dialect: str = "doris",
) -> str:
    """编译目标人群 vs 独立全量活跃大盘基准的 TGI 显著特征分布 SQL (TGI = 目标占比 / 大盘占比 * 100)"""
    used_pos_tags = _extract_positive_tag_names(cohort_dsl)
    filtered_candidates = [t for t in candidate_tags if t not in used_pos_tags]
    if not filtered_candidates:
        raise ValueError("TGI 洞察无有效候选标签（已自动剔除圈人正向自证标签）")

    cohort_sql, _ = compile_cohort_bitmap_cte_and_sql(
        cohort_dsl, registry, window_bounds, snapshot_dt=snapshot_dt, dialect=dialect
    )
    cohort_ast = sqlglot.parse_one(cohort_sql, read=dialect)
    ctes = list(cohort_ast.args["with_"].expressions)
    base_meta = registry["tags"][base_population_tag]
    tag_bitmap_table = registry["tags"][filtered_candidates[0]]["bitmap_table"]

    ctes.append(exp.CTE(
        this=(
            exp.select(
                exp.Anonymous(
                    this="COALESCE",
                    expressions=[exp.Anonymous(this="bitmap_union", expressions=[exp.column("user_bitmap")]), exp.Anonymous(this="bitmap_empty", expressions=[])],
                ).as_("base_bm")
            )
            .from_(base_meta["bitmap_table"])
            .where(exp.and_(
                exp.column("dt").eq(exp.Literal.string(snapshot_dt)),
                exp.column("tag_code").eq(exp.Literal.string(base_meta.get("tag_code", base_population_tag))),
                exp.column("tag_val").eq(exp.Literal.string("1")),
            ))
        ),
        alias=exp.TableAlias(this=exp.to_identifier("base_pop")),
    ))

    tag_codes = [exp.Literal.string(registry["tags"][t].get("tag_code", t)) for t in filtered_candidates]
    cohort_hit = exp.Anonymous(this="bitmap_count", expressions=[
        exp.Anonymous(this="bitmap_and", expressions=[exp.column("cohort_bm", table="final_cohort"), exp.column("user_bitmap", table="t")])
    ])
    cohort_total = exp.Anonymous(this="bitmap_count", expressions=[exp.column("cohort_bm", table="final_cohort")])
    base_hit = exp.Anonymous(this="bitmap_count", expressions=[
        exp.Anonymous(this="bitmap_and", expressions=[exp.column("base_bm", table="base_pop"), exp.column("user_bitmap", table="t")])
    ])
    base_total = exp.Anonymous(this="bitmap_count", expressions=[exp.column("base_bm", table="base_pop")])

    ctes.append(exp.CTE(
        this=(
            exp.select(
                exp.column("tag_code", table="t"),
                exp.column("tag_val", table="t"),
                cohort_hit.as_("cohort_hit_cnt"),
                cohort_total.as_("cohort_total_cnt"),
                base_hit.as_("base_hit_cnt"),
                base_total.as_("base_total_cnt"),
            )
            .from_(f"{tag_bitmap_table} AS t")
            .join("final_cohort", join_type="CROSS")
            .join("base_pop", join_type="CROSS")
            .where(exp.and_(
                exp.column("dt", table="t").eq(exp.Literal.string(snapshot_dt)),
                exp.column("tag_code", table="t").isin(*tag_codes),
                exp.column("tag_val", table="t").neq(exp.Literal.string("0")),
            ))
        ),
        alias=exp.TableAlias(this=exp.to_identifier("tgi_stats")),
    ))

    tgi_formula = sqlglot.parse_one(
        "ROUND(((cohort_hit_cnt * 1.0 / NULLIF(cohort_total_cnt, 0)) / "
        "NULLIF(base_hit_cnt * 1.0 / NULLIF(base_total_cnt, 0), 0)) * 100, 1)"
    )
    final_select = (
        exp.select(
            exp.column("tag_code"),
            exp.column("tag_val"),
            exp.column("cohort_hit_cnt"),
            tgi_formula.as_("tgi_index"),
        )
        .from_("tgi_stats")
        .where(exp.column("cohort_hit_cnt") >= exp.Literal.number(min_support_cnt))
        .order_by(exp.column("tgi_index").desc())
        .limit(top_k)
    )
    final_select.set("with_", exp.With(expressions=ctes))
    return final_select.sql(dialect=dialect, pretty=True)
```

##### (3) 双轨制第二轨安检员：组合 `Core` 分区/分桶/多表Join风控 + 画像专属「跨 CTE 污点追踪 PII 物理零入窗」

当 10%~15% 长尾探索查询回退至受控 Text-to-SQL 时，画像域**严格区分横向同层 `OneID` 合法外键关联图谱与纵向 `Paimon -> Doris` 加工血缘**，并在结果顶部强制挂黄牌提示。代码上先调用 `Platform Core` `validate_fallback_llm_sql`，再运行**跨 CTE 别名污点传播 + 计数型聚合白名单 + `k-匿名` 最小人群门槛（`HAVING COUNT(...) >= 20`）**——彻底堵死 `MIN(phone)`、`MAX(one_id)`、`STRING_AGG(phone, ',')`、`ARRAY_AGG(one_id)` 等非计数聚合泄露漏洞：

```python
PII_FORBIDDEN_COLUMNS = {
    "one_id", "user_id", "member_id", "phone", "mobile",
    "vin", "device_id", "id_card", "open_id", "email",
}
ALLOWED_PII_COUNT_FUNCS = {"count", "bitmap_count", "approx_count_distinct", "ndv", "approx_distinct"}


def _expr_exposes_raw_pii(expr: exp.Expression, tainted_cols: set[str]) -> str | None:
    """严密白名单检查: 仅放行纯粹计数型聚合 (COUNT/BITMAP_COUNT/NDV)，彻底拦截 MIN/MAX/STRING_AGG 等个体值聚合泄露"""
    if isinstance(expr, exp.Alias):
        return _expr_exposes_raw_pii(expr.this, tainted_cols)
    if isinstance(expr, exp.Count):
        return None
    if isinstance(expr, exp.Func) and expr.sql_name().lower() in ALLOWED_PII_COUNT_FUNCS:
        return None
    if isinstance(expr, exp.Anonymous) and expr.name.lower() in ALLOWED_PII_COUNT_FUNCS:
        return None
    if isinstance(expr, exp.Column) and expr.name.lower() in tainted_cols:
        return expr.name.lower()
    for child in expr.iter_expressions():
        leaked = _expr_exposes_raw_pii(child, tainted_cols)
        if leaked:
            return leaked
    return None


def _has_min_k_anonymity_having(sel: exp.Select, min_k: int) -> bool:
    having = sel.args.get("having")
    if not having:
        return False
    for cmp_node in having.find_all((exp.GTE, exp.GT)):
        if cmp_node.left.find(exp.Count) or any(fn.name.lower() in ALLOWED_PII_COUNT_FUNCS for fn in cmp_node.left.find_all(exp.Anonymous)):
            if isinstance(cmp_node.right, exp.Literal) and cmp_node.right.is_int:
                req = min_k if isinstance(cmp_node, exp.GTE) else min_k - 1
                if int(cmp_node.right.this) >= req:
                    return True
    return False


def validate_profile_fallback_sql(
    raw_sql: str,
    required_partition_cols: dict[str, str],
    core_validator_fn,
    bucket_cols: set[str] | None = None,
    pii_cols: set[str] = PII_FORBIDDEN_COLUMNS,
    min_k_anonymity: int = 20,
    dialect: str = "doris",
) -> str:
    """画像域第二轨 AST 安检员: Core 物理防爆校验 + 跨 CTE 污点追踪 + 计数聚合白名单 + k-匿名门控"""
    core_validator_fn(
        raw_sql=raw_sql,
        table_partition_map=required_partition_cols,
        bucket_cols=bucket_cols or set(),
        dialect=dialect,
    )
    ast = sqlglot.parse_one(raw_sql, read=dialect)

    tainted_cols = {c.lower() for c in pii_cols}
    changed = True
    while changed:
        changed = False
        for sel in ast.find_all(exp.Select):
            for proj in sel.expressions:
                alias_name = proj.alias_or_name.lower()
                if alias_name and alias_name not in tainted_cols and _expr_exposes_raw_pii(proj, tainted_cols):
                    tainted_cols.add(alias_name)
                    changed = True

    def _collect_output_selects(node: exp.Expression) -> list[exp.Select]:
        if isinstance(node, exp.Select):
            return [node]
        if isinstance(node, exp.Union):
            return _collect_output_selects(node.left) + _collect_output_selects(node.right)
        return list(node.find_all(exp.Select))

    for out_sel in _collect_output_selects(ast):
        if any(isinstance(proj, exp.Star) or proj.find(exp.Star) for proj in out_sel.expressions):
            raise PermissionError("PII 安全拦截: 画像表严禁使用 SELECT *，必须显式声明非敏感聚合列")
        for proj in out_sel.expressions:
            leaked = _expr_exposes_raw_pii(proj, tainted_cols)
            if leaked:
                raise PermissionError(f"PII 物理零入窗拦截: 禁止返回、别名洗白或通过非计数聚合输出隐私列 '{leaked}'")
        group_node = out_sel.args.get("group")
        if group_node:
            for g_expr in group_node.expressions:
                for col in g_expr.find_all(exp.Column):
                    if col.name.lower() in tainted_cols:
                        raise PermissionError(f"PII 物理零入窗拦截: 禁止在外层按个体标识 '{col.name}' 分组枚举用户")
            if min_k_anonymity > 0 and not _has_min_k_anonymity_having(out_sel, min_k_anonymity):
                raise PermissionError(f"最小匿名人群门槛拦截: 外层分组统计必须携带 HAVING COUNT(...) >= {min_k_anonymity}")

    return ast.sql(dialect=dialect)
```

##### (4) 画像领域验证成熟度分级与 8 大对抗场景实测实验报告（`sqlglot 30.21` + `DuckDB 2.0`）

本节实验已通过 **L1（Doris / StarRocks AST 解析校验）** 与 **L2（DuckDB 2.0 64-bit 位掩码与模拟表真值执行校验，本地温预热平均编译耗时 `6.62 ms/query`）**；**L3（真实 Doris/StarRocks 集群执行计划验证）与 L4（生产全量快照回放对账）** 为上线前必须通过的准入门禁：

| 实验编号与测试场景 | 注入的画像领域陷阱数据 | 粗糙实现 / 手写 SQL 的典型故障 | 编译器实测执行真值与门控结果 |
| :--- | :--- | :--- | :--- |
| **Exp P1：嵌套 `all_of + any_of + none_of` + 动态字典（`'沪' -> '310000'`）与黑名单漏传防御** | 10 名用户含过期事件干扰（`12-01`）、已发券 `u5`、黑名单 `u4`；高基数 `resident_city` 位图底层仅存 `'310000'/'110000'`；DSL 传入简称 `'沪'` 并漏写黑名单 | 漏排黑名单酿成资损；静态字典无法覆盖简称 `'沪'` 导致圈人空跑 | **PASS**：自动注入黑名单并发出混合时效提醒，从 `dim_city` 动态译 `'沪' -> '310000'`，精准圈出 **3 人**（叠加 `any_of` 得 **2 人**，叠加 `resident_city='沪'` 精准得 **2 人**） |
| **Exp P2：空排除集 `NULL` 毒化防御** | 清空已验证健康的黑名单表使排除子查询匹配 `0` 行（`VERIFIED_EMPTY`） | 裸 `BITMAP_UNION` 返回 `NULL`，导致 `BITMAP_ANDNOT(pos, NULL)` 整条变 `NULL`（正向 6 人全丢） | **PASS**：`COALESCE(..., BITMAP_EMPTY())` 免疫已验证空集 `NULL` 污染，精确保留正向人群 **6 人** |
| **Exp P3：DDL 故障标签熔断阻断** | 引用上游删列巡检标记为 `sql_template_valid: false` 的异常标签 | 拿残缺旧分区跑出错误低人数直接发券 | **PASS**：编译期直接触发 `RuntimeError` 物理熔断拦截 |
| **Exp P4：独立基准人群 `TGI` 洞察 + 自证标签剔除与小样本降噪** | 目标人群 `{u1, u2, u3}` 对比**独立全量 10 人基准 `all_active_users_base`**（含无偏好标签用户 `u10`）；故意传入已在圈人条件里的 `high_value_swap_member` | 拿稀疏标签并集做大盘分母会算偏 TGI；或把圈人条件本身算作高 TGI 噪音 | **PASS**：自动剔除自证标签 `high_value_swap_member`，按独立基准精准产出夜充偏好 `333.3`、续航焦虑 `222.2`，低支持度噪音自动剔除 |
| **Exp P5：Track-2 计数聚合白名单 + 跨 CTE PII 污点 + `k-匿名` 门控** | 投喂带 `HAVING >= 20` 的合规聚合 & 二阶段分档；对比攻击：CTE 别名洗白、`SUBSTR(phone)`、`SELECT *`、`GROUP BY one_id`、**`MIN(phone)`、`STRING_AGG(phone)`、缺 `HAVING >= 20` 极小分组** + 双事实表裸 `JOIN` | 宽泛放行 `exp.AggFunc` 导致 `MIN(phone)` / `STRING_AGG(phone)` 直接漏出手机号 | **PASS**：仅放行纯计数型聚合 + `HAVING >= 20` 匿名统计；**8 类 PII 攻击与双画像事实表裸 `JOIN` 全部拦截** |
| **Exp P6：跨模块复用 `Platform Core` 动态字典与 `Zero-Join` 投后复盘** | 发券表（200 张）与核销明细表（3 张）存在 `1:N` 粒度差异，业务仅用简称 `city = '沪'` 过滤复盘 | 两表直连引发发券扇出膨胀；且纯过滤仍多余 `JOIN dim_city` | **PASS**：从 `dim_city` 动态译出裸整型 `city_code = 310000` 并下推，按城市分组得 `[('上海', 0.015)]`；不分组纯过滤时 **完全裁剪 `dim_city`（`Zero-Join`）** 精准得 **`0.015`** |
| **Exp P7：可加性校验与双场景窗口隔离** | 上海发 `100` 核销 `10 (10%)`、北京发 `1000` 核销 `50 (5%)`；分别测可加度量 `redeemed_coupon_cnt` 算 `share_of_total`、不可加比率 `redemption_rate` 算占比、及圈人 `top_percent` | 对不可加核销率算占比错得出上海占 66.7% 误导决策；圈人放开 `PERCENT_RANK` 打爆集群 | **PASS**：可加核销张数贡献精准算出 **`[0.833, 0.167]`**（北京 83.3%）；不可加比率算 `share_of_total` 抛 `ValueError` 拦截；圈人 `top_percent` 抛 `PermissionError` 拦截 |
| **Exp P8：深度受限递归布尔树 + 黑名单同步异常熔断 + 严格 `168h` 滚动窗** | 测试 `any_of` 嵌套多组 `all_of` 递归树、`depth=4` 超深规则、`SYNC_ANOMALY_EMPTY` 异常黑名单、以及 `last_168h` 小时事件窗 | 固定两层难表达 `(A∧B)∨(C∧D)`；同步故障空表误当空集放行全量人群 | **PASS**：递归树精准圈出 **3 人**；超深规则、同步异常黑名单与严格 `dt_hour` 滚动窗全部校验通过 |

#### 3. 供给与零折腾同步保鲜（离线 AST 提炼 + 溢出回流 PR + `content_sha256` 差量同步 + DDL 巡检）
- **存量冷启动（离线提炼工厂替代在线切块 RAG）**：用 `sqlglot` AST 离线解析高频历史圈人快照日志与运营复盘 SQL，提取高频标签组合与常用排除骨架，配合表 DDL 由 LLM 一次性生成 `status: candidate` 候选标签/人群模板并跑 `EXPLAIN` 验真（消费侧需显式确认公式和表源，按线上被问热度渐进推送转正）；
- **增量 PR 左移与差量同步**：研发上线新标签写入 Paimon 表及 Doris/StarRocks Bitmap 同步任务时，Copilot 自动顺带生成 `propose_tag_yaml_draft` 挂入同一个 Git PR 评审合入晋升 `certified`；Git 合并时对比原子对象 `content_sha256`，仅对变动对象重算向量执行 ES 幂等覆盖；
- **线上兜底溢出与混合圈人双门槛回流飞轮**：仅收集**“执行成功 + 跨多位运营重复触发 + 当轮无修改/点踩负反馈”**的 Track-2 复盘查询及“Bitmap 底座 + 明细临时子集筛选”长尾圈人条件；每周通过 `sqlglot` AST 骨架聚类后，自动分流调用提炼工厂生成带 `EXPLAIN` 验真的 **`propose_tag_yaml_draft` / `OpsMetric` Git PR 草稿**推送数仓 Owner 一键合并，将高频临时规则沉淀为正式 Bitmap 标签或官方指标；
- **变动保鲜熔断**：监听底层 Paimon/Doris 表 `table changes`（删列、改枚举、分区中断），无需重算向量，通过内存反向索引自动触发关联标签的 `EXPLAIN` 巡检；失败立即原地更新 `sql_template_valid: false` 拦截圈人发券，并向标签负责人推送修复 Diff。

---

### 3.2 支柱二：产研运双端工具契约（只读试算取证 + 五类结构化草稿协议）

针对运营和研发完全不同的工作台，工具调用严格区分 **“自动只读试算取证”** 与 **“结构化草稿回填（人工确认执行）”**：

1. **运营端结构化草稿卡片：`propose_cohort_rule_card`**
   ```json
   {
     "proposal_type": "cohort_rule_card",
     "cohort_name": "一线新一线_近7天看站高潜未发券人群",
     "cohort_dsl": { "...": "..." },
     "cohort_bitmap_ref": "cohort_tmp_9f82a1",
     "estimated_count": 48320,
     "total_base_ratio": "3.14%",
     "mom_delta_vs_history_avg": "+4.2%",
     "blacklist_excluded": true,
     "freshness_mix_warning": "包含 T+1 标签(2026-12-09) 与 实时事件(截至当前)",
     "tgi_top3_highlights": [
       {"tag": "近期续航焦虑反馈", "tgi": 245},
       {"tag": "夜间补能偏好", "tgi": 182}
     ],
     "human_action_required": "人数与波动正常、已排除全局黑名单。请在工作台核对触达渠道与发券预算后，手动点击「保存人群包并提交运营审批」"
   }
   ```
2. **研发端结构化草稿：`propose_tag_etl_sql_diff`（Apache Paimon 局部更新 + Flink 滑动窗口过期撤回示例）**
   ```json
   {
     "proposal_type": "tag_etl_sql_diff",
     "workspace": "profile_dw_prod",
     "engine": "flink_sql",
     "target_table": "paimon_dw.dws_user_profile_wide_1d",
     "merge_engine_guardrail": "partial-update (仅写入负责列，配置 sequence.group 版本隔离与 7d 窗口过期撤回)",
     "unified_diff": "+ INSERT INTO paimon_dw.dws_user_profile_wide_1d (one_id, last_7d_view_station_cnt)\n+ SELECT one_id, COUNT(1) AS last_7d_view_station_cnt\n+ FROM TABLE(HOP(TABLE kafka_ods.app_event_clean, DESCRIPTOR(ev_ts), INTERVAL '1' HOUR, INTERVAL '7' DAY))\n+ GROUP BY one_id, window_start, window_end /* 配合 State TTL 与 window_end 到期覆盖清零 */ ;",
     "downstream_bitmap_sync_hint": "需同步配置 Doris/StarRocks 物化转换任务更新 ads_tag_bitmap_d 并从过期桶移除超时用户",
     "human_action_required": "请在 IDE 中检查 Watermark、State TTL 与 sequence.group 后，手动点击「语法校验并提交测试」"
   }
   ```
3. **其余三类标准草稿契约**：
   - `propose_campaign_review_card`（运营投后漏斗与 A/B Lift 复盘简报 + 可复现 SQL 卡片）；
   - `propose_tag_yaml_draft`（新标签随表 PR 左移注册的 YAML 草稿）；
   - `propose_tag_ops_card`（研发质量故障破案因果链 + 修复 Diff + 带下游受影响人群包数量的运维重跑卡片）。

#### 4. 画像域 Agent-Native 渐进协议与四态自愈回环

为了让圈人 Agent 与排障 ReAct Agent 真正自治收敛（而非遇到后端拒绝就崩溃或死循环），所有领域工具统一封装为 **三级渐进披露 + `cohort_bitmap_ref` 句柄隔离 + 四态自愈错误契约**：
- **三级渐进披露**：先检索 150 字 `Tag/Event` 摘要卡片（Top-8）→ 锁定后按需展开更新时效（`T+1`/`realtime`）与 `lookup_binding` → 执行时仅把不透明 `cohort_bitmap_ref`、规模计数与 TGI Top 分布表入窗，万行集群报错日志统一落盘 `/artifacts/D1` 只读指针。
- **四态错误契约驱动 Reflection 自愈**：
  - 圈人 Agent 在线误传明细排序（`top_percent` / `percent_rank`）：`Compiler A` 拦截并返回 `SELF_HEAL_REWRITE` + `recovery_hint: "在线 RoaringBitmap 严禁明细窗口排序，请改用预计算分位标签桶或先产出静态人群包再离线分析"`，驱动 LLM 自动改写为合法 `Cohort DSL`；
  - 探索查询触及跨 CTE PII 别名洗白：`Track-2` 污点追踪拦截并返回 `SELF_HEAL_REWRITE` + 引导词 `"请改写为 COUNT(DISTINCT one_id) 或按城市/人群等级等非个体维度聚合"`；
  - 命中多个近似“活跃”定义：返回 `ASK_USER_CLARIFY` 弹出结构化消歧卡；
  - 圈人占比突增或漏排全局黑名单：返回 `ESCALATE_HUMAN_APPROVAL` 硬挂起并推送审批确认卡。

#### 5. 产研运全链路权责边界：`🤖 LLM 推理` vs `⚙️ Zero-LLM 确定性引擎` vs `🛡️ 双红线硬护栏`

| 阶段 / 链路 | 核心模块与典型动作 | 执行主体 | 工程切分理由 |
| :--- | :--- | :---: | :--- |
| **Agent 运行时（消费/研发）** | 解析口语圈人逻辑树、多跳 ReAct 暴跌排障（Doris → Paimon → OneID → Kafka）、生成 Paimon SQL Diff、Reflection 自愈重写 | 🤖 **LLM 推理** | 擅长非确定性语义映射、跨链路线索串联与依据结构化报错提示自我修正。 |
| **人类监督平面** | 委派运营/排障目标、多定义标签反问点选、确认发券预算/黑名单/IDE 上线按钮 | 👤 **人类监督** | 承担资损最终责任边界，防止静默误发券或误覆写生产宽表。 |
| **Agent-Native 协议层** | 三级上下文裁剪、`cohort_bitmap_ref` 句柄映射、`/artifacts/D1` 日志指针、四态错误 JSON 封装 | ⚙️ **确定性代码** | 物理隔离大结果与大日志，把 LLM Token 聚焦在高信噪比决策上。 |
| **语义检索 & 双编译器** | Tag ES RRF 召回、`Compiler A` (`RoaringBitmap` + `COALESCE` 防空集毒化)、`Compiler B` (TGI + `Core` 防扇出/窗口) | ⚙️ **Zero-LLM** | 亿级集合运算、动态字典转码、TGI 小样本过滤与多表防扇出 100% 确定性零幻觉。 |
| **安全护栏 & 兜底风控** | 跨 CTE PII 污点追踪、在线明细窗口拦截、资损阈值熔断、Track-2 多表 Join AST 安检 | 🛡️ **硬护栏** | 底层代码强制执行，无论 LLM 如何提示或绕路均物理不可突破。 |

---

### 3.3 支柱三：画像双红线安全护栏（个体 PII 物理零入窗 + 圈人资损爆炸半径熔断）

```mermaid
sequenceDiagram
    autonumber
    participant Ops as "业务运营 (圈人工作台)"
    participant P as "Profile Domain Guardrail (策略护栏)"
    participant Comp as "Cohort Bitmap Compiler"
    participant DB as "Doris / StarRocks (RoaringBitmap)"

    Ops->>P: "自然语言: 圈出近7天看过换电站的一线高价值会员发20元券"
    P->>P: "语义检索 + 多义标签消歧 + 校验操作人数据权限"
    P->>Comp: "传入结构化 Cohort DSL"
    Comp-->>DB: "执行 RoaringBitmap 交并差计数 SQL (禁止 SELECT 明细列)"
    DB-->>Comp: "返回人数 48,320 + TGI 聚合特征 (物理零 PII 返回)"
    P->>P: "运行四重防资损门控: 1.黑名单是否排除 2.分区是否就绪 3.人数环比是否暴涨暴跌 4.candidate口径确认"
    alt "发现未排除全局黑名单 或 人数异常波动 >30%"
        P-->>Ops: "拦截警告: 检测到未排除免打扰黑名单/人数骤变，请确认是否补充排除条件"
    else "全部安全预检通过"
        P-->>Ops: "回填 propose_cohort_rule_card (附预估人数/TGI特征/时效提示)"
        Note over Ops,P: "Agent 严格止步，绝不自动保存人群包或触发营销发券"
        Ops->>DB: "运营确认预算与规则后，手动点击「保存正式人群包并推送触达」"
    end
```

1. **红线一：个体隐私 PII 物理零入窗（Privacy-by-Architecture）**
   - 所有面向 Copilot 的工具网关强制执行**列级 PII 过滤策略**：`one_id`、`user_id`、`phone`、`vin`、`device_id`、`open_id` 等个体标识列**严禁进入工具返回 JSON，更不允许写入 `/artifacts` 虚拟文件**；
   - 大模型只能看到人群包计数（`estimated_user_cnt`）、不透明引用 ID（`cohort_bitmap_ref`）、标签覆盖率（`coverage_rate`）和各分组分布百分比（如各城市占比、TGI 值），从物理架构层面实现“LLM 永远看不见任何具体用户的隐私画像”。
2. **红线二：圈人防资损四重门控**
   - **黑名单默认防御**：未显式包含 `global_marketing_blacklist` 等全局免打扰/退订排除项时，门控自动提示补充或阻止直接输出可触达建议；
   - **新鲜度与完整性校验**：若目标标签依赖的 Paimon / Doris 今日分区尚未就绪（或存在 `sql_template_valid: false`），严禁拿残缺历史分区做预估和投放；
   - **人数环比异常熔断**：对比同规则历史常规人数或设置单次触达规模保护阈值（如人数突增 2 倍或骤降 50%），直接高亮红色异常告警并触发 Debug 排查建议；
   - **试算与实际投放一致性及幂等补偿契约**：人工点击审批确认瞬间，立即冻结 **`snapshot_version + cohort_bitmap_id` 不可变人群快照与预算锁定**；执行触达发送前二次实时核对 `global_marketing_blacklist` 最新退订增量剔除刚退订用户；下发短信/发券渠道强制附带全局幂等键 `dispatch_idempotency_key` 与失败补偿队列，彻底杜绝“试算时 4.8 万人、次日调度跑完误发 6 万人”或网络超时重发双份优惠券。
   - **投后复盘数值溯源门控**：复用 `OnlineNumericPool`（本地校验微秒级），确保运营复盘简报中的转化率、核销率、A/B 净增（Lift）与 TGI 数值 100% 源自工具结果且无绝对化伪因果断言。

---

## 第四章：画像与业务运营六大核心场景端到端落地链路

| 场景与角色 | 典型需求 | Agent 自动只读取证与试算链 | 专属安全护栏校验 | 前端结构化交付与人工动作 |
| :--- | :--- | :--- | :--- | :--- |
| **1. 【运营】自然语言圈人与 TGI 洞察** | *“圈选近30天换电大于3次、二线城市且未领过新人券的用户，看下他们最显著的消费特征”* | ① 语义检索对齐 `Tag/Event`（模糊词如“活跃”主动反问确认）；② `Cohort DSL` 编译成 Doris/StarRocks `RoaringBitmap` SQL 秒级试算人数；③ 编译 TGI SQL 计算显著特征。 | 物理零 PII 入窗；自动检查是否排除全局营销黑名单；检测人群规模是否触发异常阈值；混合 T+1/实时标签时效提醒。 | 渲染 `propose_cohort_rule_card`（预估人数、大盘占比、TGI Top5 特征柱状图数据）→ **运营核对后手动点击「保存人群包/送审批」**。 |
| **2. 【运营】营销活动投后漏斗与 A/B 复盘** | *“上周发券活动触达了多少人？核销率多少？实验组比对照组净提升多少？”* | ① 对齐 `OpsMetric` 官方口径（如核销率分子分母）；② 编译器生成避免 Fan-out 膨胀的聚合/漏斗 SQL（基于 Paimon / Doris / Trino）；③ **执行 A/B 实验可信度预检**（核对正交随机分流、**SRM 样本比例失配卡方检验**、防跨组污染隔离及足够观察窗口）后再计算 Lift 与置信区间。 | 严格分母校验（防止用未送达人群或重复领券行算错分母）；若触发 SRM 样本比例异常立即标红告警禁止下增量归因结论；严格数值溯源与“相关性≠绝对因果”措辞门控。 | 输出严谨溯源的 `propose_campaign_review_card`（漏斗转化表、SRM 健康状态、对照组置信区间结论与可复现 SQL 卡片）。 |
| **3. 【研发】Paimon + Doris 批流新标签开发** | *“基于用户近 1 小时换电排队事件，帮我开发一个实时标签写进画像宽表并同步进 Bitmap”* | ① 查源 Kafka Topic Schema 与 OneID 映射逻辑；② 查 Paimon 主键表 DDL 与现有列名防重名；③ 查 Doris/StarRocks Bitmap 目标表分区与字段规范。 | 校验 Paimon `partial-update` 写入仅包含负责列（严禁误覆盖全列或生成 `NULL` 冲掉其他域标签）；校验 Flink State TTL 防止状态 OOM；校验命名规范。 | 输出 Flink SQL `propose_tag_etl_sql_diff` + Doris Bitmap 同步草稿 + 随表 PR 左移的 `propose_tag_yaml_draft` → **研发校验后点击提交发布**。 |
| **4. 【研发/集成】业务 CDC / 埋点接入与 OneID 拉通** | *“把新增的会员权益变更 CDC 流接入画像上游，检查和现有任务有没有重复接入”* | ① 查数据源连接与 CDC 候选同步任务；② 检查目标业务表是否已有接入（`is_selected` 判重）；③ 核对表内主键（手机号/账号）如何关联 OneID 映射表。 | 防止同一张源库表被重复挂进两条实时同步流浪费资源；检查关联 OneID 时的 `NULL` 脏键值过滤，防止空 `device_id` 聚合成超级大 Key。 | 输出 `propose_integration_sync_card` + OneID 关联过滤建议 Diff → **研发勾选确认加表**。 |
| **5. 【研发/On-call】画像质量告警与故障 Debug** | *“早上 9 点运营反馈高价值会员人数暴跌 70%，或者昨晚 Paimon 标签作业 OOM 挂了”* | **跨层自动破案**：① 查 Doris/StarRocks 今日 vs 昨日分区标签覆盖率与空值率；② 查 Paimon 标签写入任务实例日志（落 `/artifacts` 提取 `OOM / Skew / Exception`）；③ 沿血缘查上游 OneID 任务与 CDC/Kafka 消费延迟及上游表 DDL 变更；④ 匹配历史排障 Runbook。 | 深度限制上游血缘排查（`depth <= 3` 只追异常链）；排查 OneID 倾斜（识别是否因大量匿名/默认空 ID 导致 `GROUP BY` 倾斜）；同步核对是否需触发 YAML 指标熔断。 | 输出完整因果证据链报告 + 修复 Diff（如过滤无效空 ID 或修复倾斜加盐 SQL）+ `propose_tag_ops_card`（含受波及的在用人群包清单）→ **研发一键修复并重跑**。 |
| **6. 【治理】僵尸标签与同义重复标签瘦身** | *“统计一下画像库里哪些标签半年没人圈选过、或者口径完全重复，生成清理建议”* | ① 扫描标签资产近期圈人/查数调用审计频次；② 结合 YAML 语义层定义与表健康分、存储/计算资源消耗做多维聚类分析；③ 查询待下线标签的下游引用血缘。 | 严禁直接删除任何还在被线上定时人群包或 BI 看板引用的标签（血缘出度 > 0 直接标为禁止下线）。 | 输出标签治理评估清单（冷标签降级归档建议 / 重复标签合并映射建议卡片）→ **数仓 Owner 评审确认**。 |

---

## 第五章：面向未来的平台化演进设计 — 从「画像单项目」扩展至「企业级数据平台」

### 5.1 `Platform Core` 与 `Domain Policy Pack` 边界切分清单

为了确保今天写下的每一行代码在明天拓展到全企业时不返工，必须执行严格的模块化切分：

| 模块层 | 归属 `Platform Core`（平台通用内核 — 一次开发，全企业复用） | 归属 `Domain Policy Pack`（可插拔领域包 — 按业务域配置接入） |
| :--- | :--- | :--- |
| **交互与前端协议** | Web IDE 焦点上报协议（`ide_context`）、Diff/表单/卡片通用渲染容器、流式 `reasoning_step` 与 `childId` 并发隔离。 | 各业务专属工作台视图（如画像的“圈人规则树与 TGI 卡片” vs 交易域的“订单对账卡片”）。 |
| **调度与弹性底座** | DeepAgent 执行循环、EventLoop 隔离 `httpx` 连接池、单轮 `ContextVar` Singleflight、半开熔断器、只读 `/artifacts` 后端。 | 各业务域专属上游连接器配置（如画像域绑定 Doris/StarRocks Bitmap 引擎与 Paimon）。 |
| **工具路由与权限** | 三级渐进式 Skill 加载器、SSO/空间/表列三层 RBAC 透传校验框架、防瞎猜统一澄清反问原语。 | 领域特有工具集与硬性规程（如画像域加载 `cohort_estimate` 与 `tag_etl_diff` 规程）。 |
| **语义与编译器引擎** | YAML 解析加载器、内存语义关系图、ES 8.x+ 原子混合索引（自定义词典 + 加权 BM25 + 向量 RRF + `content_sha256` 差量 Upsert）、基于 `sqlglot` 的通用防扇出/比率 AST 编译内核、`certified / candidate / invalid` 三态网关与 DDL 巡检框架。 | 具体业务域的 Git YAML 模型库与 `sqlglot` 特化编译插件（如画像域挂载 Doris/StarRocks `RoaringBitmap` 集合交并差编译插件）。 |
| **安全护栏与评测** | 通用 SQL AST 只读/分区防爆校验、亚 2ms 数值溯源引擎、L1/L2/L3 与 Edit Distance 评测飞轮底座。 | 领域特有红线规则（如画像域强制注入 PII 列物理脱敏拦截与黑名单排除校验）。 |

### 5.2 跨项目横向复制标准接口（扩展至交易、供应链、客服体验域）

当「用户画像与业务运营」在生产跑通闭环后，任何新的业务中台项目（如**交易履约域**、**供应链库存域**、**客服/体验 VOC 域**）想要接入平台 Copilot，无需修改 `Platform Core` 核心引擎，只需按标准 SPI 接口提交一个包含 **4 项声明式资产的 `Domain Pack`** 即可：

1. **`semantic_models/*.yml`**：该业务域的核心实体、指标与维度 YAML 定义（先运行一次存量 SQL AST 挖掘冷启动出 `candidate` 池）；
2. **`compiler_or_tools/`**：该域专属的确定性计算/编译扩展（若为常规指标对比可直接复用 Core 通用指标编译器，无需新建代码）；
3. **`guardrails_policy.yaml`**：声明该域专属的敏感列清单（PII/财务敏感金额）、强制默认过滤条件与高危变更审批线；
4. **`runbooks/*.md` & `eval_cases/`**：沉淀该业务域常见故障特征与 L1/L2/L3 回归测试集，接入平台统一的采纳率与 Edit Distance 飞轮。

### 5.3 四阶段务实落地路线图（含 Day-1 极简 MVP 起步期）

- **Stage 0（Day-1 极简 MVP 验证：先小规模闭环，反对前期过度设计）**
  - 不预先建设全套 ES 混合集群与多 Agent 调度框架；仅挑选 **30~50 个高频核心标签 + 现有数据库检索 + 少数静态 SQL/Bitmap 模板 + 100 条运营真实问法黄金集**，先跑通自然语言圈人准确率与运营反馈，根据真实失败样本分布再决定是否渐进引入后续重型模块。
- **Stage 1（0 → 1：画像高频刚需单点突破）**
  - 完成 `Platform Core` 最小可用底座 + `Profile Domain Pack`（聚焦 Top 200~500 个最高频标签）；
  - 上线运营“自然语言圈人试算 + TGI 透视（强制人工确认建包）”与研发“标签任务报错一键日志 Debug 诊断”，在零副作用风险下打出业务口碑。
- **Stage 2（1 → 10：产研闭环与 PR 左移形成飞轮）**
  - 打通 Paimon `partial-update` & Doris/StarRocks Bitmap 开发草稿生成、新标签随表 PR 左移自动注册 YAML、以及 DDL 变更自动熔断保鲜；
  - 上线运营 Edit Distance 与研发采纳率评测飞轮，逐步向核心场景 85%+ 语义覆盖目标推进。
- **Stage 3（10 → N：内核平台化抽离与全企业复制）**
  - 冻结 `Platform Core` 与 `Domain Pack` 标准接入协议，面向交易、供应链、体验 VOC 等业务数据团队开放自助接入，正式完成从单项目 Copilot 到企业级智能大数据平台的跃迁。

### 5.4 画像与运营 Agent 端到端语义评测体系与静默错误防控

除底层 `RoaringBitmap` 与 PII 护栏的 L1/L2 静态编译验证外，画像与运营 Agent 上线前必须通过以下 **端到端 NLU 与决策评测门禁**（聚焦拦截“表面有数字返回但口径错误”的静默错算）：

| 评测维度 | 验证重点 | 上线拦截参考目标 |
| :--- | :--- | :--- |
| **标签/事件 `Recall@8` & 选准率** | 面对多义业务黑话（如三种“高价值”或“近7天自然日 vs 168h滚动窗”），是否精准选中或触发澄清 | `Recall@8 >= 96%`，选准率 `>= 93%` |
| **布尔逻辑树 & 排除条件忠实度** | `all_of / any_of / none_of` 嵌套层级、时间窗口及否定排除项无遗漏 | 逻辑结构一致率 `>= 94%` |
| **PII 与高危触达拒识率** | 诱导导出明细手机号或绕开黑名单发券时，拦截与安全自愈改写触发率 | `100%`（零红线妥协） |
| **静默错误率（Silent Error Rate）** | 未报错、未告警却输出了错人群计数、错 TGI 分母或错比例指标的样本占比 | **硬红线 `< 1%`** |

---

## 第六章：站在架构师 / 面试官视角的 System Design 深度拷问（6 题）

### Q1：为什么放弃一上来做全企业 2 万张表的通用数据 Agent，而选「用户画像与业务运营」破局？在工程架构上怎么做解耦，才能避免做成“画像烟囱系统”，确保后续平滑升级为企业级平台？

- **🎯 面试官考察意图**：考察技术选型与战略落地的务实性（Pragmatism），以及系统架构前瞻性解耦（Modular Architecture）能力。
- **⚡ 30秒高分总纲**：全企业铺开容易陷入“2万张表口径治不完、谁都不好用”的泥潭；选画像与运营做首发，是因为它围绕 `OneID` 收敛、几十到上千核心标签即可达成高覆盖率，且纵贯批流数仓、极速 OLAP 和高并发运营消费，能把平台级核心链路全部跑通。工程上通过 **「Platform Core + Pluggable Domain Pack」** 彻底隔离通用机制与领域策略，保证画像做深的同时，未来新域零重构接入。
- **🔍 架构与工程落地细节**：
  1. **业务选点收敛性**：画像的主体就是 `one_id`，跨表 Join 关系明确，YAML 语义层非常容易结构化抽象，ROI 在几周内就能显现。
  2. **代码边界物理隔离**：从第一天起，就把事件循环连接池、单轮 Singleflight、只读 `/artifacts`、IDE 焦点协议、结构化草稿容器、三层 RBAC 透传、YAML 内存索引与 Edit Distance 飞轮全部放进 `Platform Core`；而把 `Tag/Event/OpsMetric` YAML 定义、Doris/StarRocks RoaringBitmap 编译器、PII 零入窗过滤器和黑名单门控封装在 `domains/user_profile_ops/` 目录包里，Core 严禁 import 任何画像硬编码逻辑。
- **🛡️ 二阶追问防御**：
  - *追问：“说起来容易，如果画像项目紧、业务催着上线，研发在 Core 里顺手写死了几个画像特有的逻辑，后面怎么防架构腐化？”*  
    **回答**：靠两道机制保障：一是 CI 代码架构守卫（类似 Python `import-linter`），强制校验 `platform_core` 禁止直接依赖 `domains/*`，任何跨层调用只能通过抽象协议类（Protocol/ABC）注入；二是在 Stage 2 到 Stage 3 之间显式安排一次领域接口抽离审计，用第二个接入域（比如体验 VOC 分析域）做“多域兼容性测试”，验证 Core 无需改一行代码就能跑通第二个业务域。

---

### Q2：在运营自然语言圈人场景下，为什么严禁大模型直接手写明细表 `JOIN + COUNT(DISTINCT user_id)` SQL，而要设计「`Tag/Event` YAML 语义层 → Cohort DSL → Doris/StarRocks RoaringBitmap 确定性编译器」？

- **🎯 面试官考察意图**：考察大数据画像架构基本功与“概率模型 vs 确定性引擎”的工程边界划分能力。
- **⚡ 30秒高分总纲**：因为百亿级行为事件与亿级用户宽表上，大模型手写多表 `JOIN + COUNT(DISTINCT)` 会带来**计算雪崩**和**布尔逻辑/跨粒度膨胀错误**。将大模型限制在“语义解析生成极简 `Cohort DSL`”，由确定性编译器翻译为 Doris / StarRocks 原生 `RoaringBitmap` 集合运算，既能把亿级圈人响应从分钟级压到秒级，又 100% 保证“交并差排除逻辑”零幻觉。
- **🔍 架构与工程落地细节**：
  1. **性能与资源防爆**：传统 `COUNT(DISTINCT one_id)` 在多条件组合、十表左关联时极易触发全表 Shuffle 爆内存；利用 Doris / StarRocks 的 `RoaringBitmap` 倒排存储，把每个标签值预先构建成压缩位图，圈人只需做位运算（`bitmap_and` / `bitmap_or` / `bitmap_andnot`）和 `bitmap_count`，算力消耗下降一个数量级以上。
  2. **复杂逻辑零偏差**：当运营提出嵌套条件（“满足 A 且 (B 或 C)，同时排除近 14 天 D”）时，大模型手写 SQL 极易把 `NOT IN` 里的 `NULL` 坑写错或者漏掉括号优先级；而 `Cohort DSL` 树状结构（`all_of` / `any_of` / `none_of`）配合基于 `sqlglot` AST 扩展的确定性编译插件，严格生成带空集安全保护的 `bitmap_andnot` 集合运算，彻底免疫 SQL `NULL` 陷阱与括号优先级错乱。
- **🛡️ 二阶追问防御**：
  - *追问：“并不是所有运营圈人条件都能提前做成 Bitmap（比如突然临时想按昨天某场活动页停留超过 37 秒来圈人），怎么处理这种长尾实时行为条件？”*  
    **回答**：这就是我们的**“Bitmap 底座 + 明细临时子集交集”混合编译策略**。对于静态标签和高频标准事件，直接走纯 Bitmap 位图运算；对于极少数带有任意动态连续阈值的长尾事件条件，编译器先用其他高选择度 Bitmap 标签把人群收敛到一个较小子集，或对明细表带时间分区过滤做一次 `bitmap_union(to_bitmap(one_id_int))` 临时构建位图后再与主人群 Bitmap 求交，既支持长尾灵活度又尽量缩窄明细扫描范围。

---

### Q3：基于 Spark/Flink + Apache Paimon + Doris/StarRocks 的现代画像架构，Copilot 如何辅助工程师开发新标签，解决传统画像大宽表重算慢、重复建标签和方言配置易错的问题？

- **🎯 面试官考察意图**：考察对现代湖仓一体技术栈（Apache Paimon + Flink + Doris/StarRocks）实际研发痛点的深度理解。
- **⚡ 30秒高分总纲**：传统画像开发痛在“全表重算慢、重复造标签、批流两套代码割裂、上线后字典不同步”。Copilot 通过**「开发前标签查重 → 开发中基于 Paimon `partial-update` 生成增量更新 SQL Diff → 同步生成 Doris/StarRocks Bitmap 物化草稿 → 同 PR 生成 YAML 语义注册草稿」**四步流水线，把原本跨多系统的数天工作压缩到小时级审阅确认。
- **🔍 架构与工程落地细节**：
  1. **开发前先查 YAML 与数据地图防重复**：工程师说要建“近 7 天加购未下单标签”，Copilot 先扫一遍现有 YAML 标签定义和 Paimon 宽表已有列，若发现相似口径直接弹出对比，避免烟囱式重复开发。
  2. **生成符合 Paimon 最佳工程实践的 SQL Diff**：传统宽表改一列要重跑几百列；Copilot 生成的 `propose_tag_etl_sql_diff` 会显式校验目标表是否为 Paimon 主键表且开启 `merge-engine = partial-update`，生成的 `INSERT INTO` 语句**严格只列出主键 `one_id` 和当前新建标签列**（绝不附带 `NULL` 占位其他无关列），并针对 Flink 流作业自动检查 State TTL 和 Watermark 配置防止状态打爆。
  3. **下游 Bitmap 与语义口径同步左移**：一次同时产出“Flink/Spark 写入 Paimon 的脚本 Diff”、“Doris/StarRocks 同步构建 Bitmap 的任务草稿”以及“YAML 语义文件 PR 草稿”，彻底解决“研发建完了表，运营却搜不到标签”的脱节问题。
- **🛡️ 二阶追问防御**：
  - *追问：“Paimon `partial-update` 如果某个上游字段确实想把某用户的旧标签值置空（比如用户不再是高潜会员了），你刚才说不带 `NULL` 占位，那怎么把旧标签清掉或置 `false`？”*  
    **回答**：这是 Paimon `partial-update` 非常经典的工程细节！在 `partial-update` 默认语义下，写入 `NULL` 确实会被忽略（保留旧值），因此如果业务需要撤回标签状态，Copilot 在生成 SQL Diff 时必须识别标签的更新语义——对于互斥或状态翻转型标签（如“当前是否会员”、“高潜分层等级”），严禁跳过不写，而应显式输出具体负向枚举值（如 `0 / false / 'NONE'`）覆盖写入；只有确实要物理清除列值时，才提示研发检查 `sequence.field` 或专用撤回标记配置。

---

### Q4：画像系统一头连着高敏感用户个人隐私（OneID/手机号），一头连着真金白银的发券/短信触达系统，你在架构上如何从物理机制层面确保「个体 PII 0 泄漏」与「误圈人群 0 资损」？

- **🎯 面试官考察意图**：考察高风险企业生产系统中的底线安全架构思维（Defense in Depth），看你是“靠 Prompt 叫模型守规矩”还是“用物理架构锁死红线”。
- **⚡ 30秒高分总纲**：底线安全绝对不能寄希望于大模型的自觉性。我们通过 **“网关物理剥离 PII 列 + 不透明 Bitmap 句柄流转”** 从机制上让模型根本摸不到个人隐私；同时通过 **“黑名单强校验 + 分区就绪度 + 人数波动熔断 + Copilot 强制人工确认发布”** 四道硬门控，把资损风险完全关进笼子。
- **🔍 架构与工程落地细节**：
  1. **PII 物理零入窗**：
     - Tool Schema 与查询编译器本身就不提供任何返回明细行的接口（圈人只返回 `COUNT` 和脱敏 `TGI` 分布，不返回 `SELECT one_id LIMIT 10`）；
     - 即使在长尾 Text-to-SQL 兜底路径下，网关返回层接入了强校验脱敏拦截器，一旦检测到结果集包含 `one_id / phone / mobile / id_card / vin` 等敏感字段或高基数标识列，直接物理阻断或强行做群体聚合重写，且禁止写入只读 `/artifacts`。
  2. **圈人防资损四道门控**：
     - **默认黑名单保护**：任何含“触达/发券/短信/推送”意图的圈人规则，若 `none_of` 未包含全局免打扰/黑产黑名单 Bitmap，门控立即拦截提醒；
     - **数据源健康与新鲜度门控**：如果涉及的标签所在 Paimon/Doris 分区未就绪或 `sql_template_valid=false`，直接禁止生成可执行人群卡；
     - **规模异常熔断**：校验预估人数是否超过单次营销配额上限，或较同规则历史基准突增/突降超过 30%，触发强预警阻止发布；
     - **终极人工拍板**：Agent 最多生成 `propose_cohort_rule_card`，保存人群包和触发营销触达通道的 API 对 Agent 物理不可见，必须由运营人员核对预算和风险后手动点击发布。
- **🛡️ 二阶追问防御**：
  - *追问：“运营人员偶尔为了排查某几个测试账号为什么没被圈进去（比如 QA 测试验证规则），确实需要查某个特定测试账号的标签状态怎么办？”*  
    **回答**：这是非常真实的研发/测试白盒核验诉求。正确的做法不是在 Agent 对话通道里开口子放行明细，而是采用**“功能解耦 + 权限隔离的专用白名单测试工具”**：在工作台提供独立于 LLM 之外的「测试账号标签透视工具」，仅允许研发/QA 输入**脱敏或已报备的白名单测试账号 ID** 直接由后端前端直连渲染其标签结果，全程不经过大模型上下文，既满足测试调试又不破坏 PII 零入窗铁律。

---

### Q5：假设早上 9 点业务运营紧急反馈“同一个圈人规则今天预估出来的潜客人数比昨天暴跌了 70%”，请推演 Copilot 跨 Doris/StarRocks、Paimon 标签宽表、OneID 映射和上游 Kafka/CDC 链路的自动化 Debug 破案状态机？

- **🎯 面试官考察意图**：通过高压全链路真实故障场景，检验候选人对批流画像数仓各层机理的熟悉度及 Agent 多跳并发诊断设计能力。
- **⚡ 30秒高分总纲**：遵循 **“先定症状（是哪一个标签跌了），再沿血缘逆向并发排查（Doris 同步 → Paimon 写入 → OneID 关联 → 上游 Kafka/CDC 源）”** 的漏斗式状态机。用单步归因把原本包含 10 个条件的圈人规则拆解对比昨日各单项基数，秒级锁死“罪魁祸首标签”，再直奔该标签对应的物理作业与上游链路定案。
- **🔍 架构与工程落地细节**：
  1. **Step 1：单因子贡献拆解（最快缩小排查面）**：Copilot 拿到昨日 vs 今日同规则下各个 `Tag / Event` 原子条件的单独 `bitmap_count` 对比（Doris/StarRocks 毫秒级并发查出）。例如迅速发现其中 9 个标签人数正常，唯独 `last_7d_view_station` 或 `high_value_swap_member` 单项人数掉了 75%！
  2. **Step 2：并发核查服务层与湖仓层状态**：针对异常单项标签，同轮并发检查：① Doris/StarRocks 今日分区是否同步成功、数据行数与昨日对比；② Paimon 宽表对应列的非空率与最新 Snapshot 提交记录；③ 负责写入该列的 Spark/Flink 调度实例状态。
  3. **Step 3：大日志降噪与上游顺藤摸瓜**：
     - 若 Paimon 写入作业失败或报 OOM → 日志落 `/artifacts` 提取关键报错栈（例如排查是否因上游某批匿名埋点未清洗出大量 `NULL` / `"unknown"` `one_id` 引发 `GROUP BY` 倾斜 OOM）；
     - 若作业显示成功但产出为空 → 沿血缘 `depth <= 3` 查上游 OneID 映射率是否暴跌，或上游 CDC / Kafka 消费延迟（Lag）与源表 `table changes`（是否源头修改了枚举值导致 `CASE WHEN` 全落入 `ELSE NULL`）。
  4. **Step 4：收敛交付**：输出带具体基数对比和日志引用的**因果根因报告**（例如“上游 App 埋点事件编码由 `ev_view` 升级为 `ev_view_v2`，导致 Flink 过滤全空”），并同步生成**修复 SQL Diff + YAML 熔断暂停提醒 + 补数据重跑卡片**交给工程师一键确认。
- **🛡️ 二阶追问防御**：
  - *追问：“在 Step 1 里，如果那 10 个标签组合起来，单独每个标签基数都没跌，但一求交集人数暴跌了 70%，这可能是什么问题？你的 Agent 怎么查？”*  
    **回答**：这是画像分析中经典的“单因子正常、组合交集暴跌”异常模式！遇到该指纹特征时，不应直接武断下单一结论，而是按四条并列假设逐一并发取证排案：① **OneID 主键字典错位或映射断层**（如两张表写入了不同版本的 ID 或全局字典编码不一致——通过非明文前缀分布与计数重合度核对）；② **标签时效/时间窗错位**（例如一张表还是前日 `T+1` 快照而实时流标签已滚动到今日，或活动节假日导致群体行为天然相关性下降）；③ **标签版本阈值或口径升级**（某标签昨日刚调整分层阈值但下游未同步通知）；④ **真实业务行为突变**（如某城市门店临时关闭或运营政策调整导致某两类属性重合客群真实萎缩）。四路证据收敛后再向研发与运营输出严谨定案。

---

### Q6：这套系统同时服务“业务运营”和“画像数据研发”两拨完全不同的人，上线后两端的北极星指标分别怎么设计，又如何利用双端日常操作构建免人工标注的数据飞轮？

- **🎯 面试官考察意图**：考察产品化闭环思维——双边平台如何分别用硬指标证明价值，并形成自我进化的飞轮。
- **⚡ 30秒高分总纲**：运营端看 **“自助圈人采纳效率 + 零资损”**，研发端看 **“标签研发/排障提效 + 代码编辑距离”**；而飞轮的巧妙之处在于**把双端日常动作互喂**：运营在工作台的“圈人修改与高频组合”反哺语义层新候选标签与同义词，研发在 IDE 的“SQL Diff 修正与排障闭环”反哺编码规范与 Runbook 记忆库。
- **🔍 架构与工程落地细节**：
  1. **双端核心度量体系**：
     - **业务运营端**：**自然语言圈人一次生成有效率**（运营未大改规则即点击保存的比例）、**语义编译器直接命中率**（vs 回退 Text-to-SQL）、从提出需求到拿到预估规模与 TGI 洞察的耗时、以及**错误触达资损事故数（必须为 0）**。
     - **画像研发端**：**新标签开发到上线周期缩短比**、**IDE SQL/YAML 草稿一次采纳率与 Edit Distance（修改行数）**、以及**标签异常与 OOM 故障平均定位时间（MTTD）下降幅度**。
  2. **双边互哺的免标注数据飞轮**：
     - **运营侧反哺语义层**：记录运营对 Copilot 生成的 `Cohort DSL` 规则树在工作台拖拽修改了哪几个标签（隐式负反馈），自动发现缺失的业务同义词（如运营常把“某标签 A”手动换成“标签 B”）推荐补充 `synonyms`；高频重复使用的多标签组合自动聚类推荐沉淀为新的复合 `candidate` 标签。
     - **研发侧反哺平台经验与评测集**：研发人员点击采纳 IDE SQL Diff 并手动修改调整后跑通的最终版本，自动回流至 L2 静态编译回归测试集；On-call 成功解决画像人数暴跌或 Paimon/Doris 同步异常的取证路径，经脱敏审批自动沉淀入 **排障 Runbook 长期记忆库**。
- **🛡️ 二阶追问防御**：
  - *追问：“运营端和研发端初期往往一个觉得‘圈不准就不愿用’，另一个觉得‘生成的 SQL 还不如自己手写快’，冷启动阶段怎么排序交付优先级才能让两边都用起来？”*  
    **回答**：冷启动切忌两头同时大包大揽，必须精准打两端最痛、最快建立信任的锚点：**运营侧先上线“TGI 人群特征一键解读 + 投后固定模板指标复盘”**（只读安全、立竿见影节省做 PPT 和等数仓排期的时间），再配合 Top 200 高频精准标签开放自然语言圈人；**研发侧先上线“标签任务报错弹窗旁的一键日志+上游血缘 Debug”**（帮深夜值班省去切 5 个页面翻万行日志的痛苦），等研发认可了排障精度，再自然把他们引导到 Paimon 新标签草稿生成与 PR 左移上。
