# bigb_stock 功能说明

本文档记录 `bigb_stock` 各模块的功能实现、数据约束、CLI 命令与 REST API 接口。

---

## 1. 模块一览

| 模块 | 主要目录 | 说明 |
| :--- | :--- | :--- |
| **基础与因果读取** | `core/`、`markets/` | 单点密钥脱敏、统一 `(code, exchange)` 标识、动态因果前复权 `PointInTimeReader`、A 股涨跌停规则与 Parquet 迁移 |
| **多源同步与盯盘** | `ingest/`、`monitor/`、`deploy/`、`scripts/` | Tushare `pro/free` 双线同步、本地涨跌停与 `moneyflow_em` 隔离、`adj_factor` 对齐闸门与小时滴灌、轻量盘中盯盘、4 容器编排与备份 |
| **业务库与接口** | `storage_pg/`、`api/`、`indicators/resampler.py` | PostgreSQL 版本化迁移与审计触发器、FastAPI 内网守卫与 JWT/Cookie 鉴权、多周期重采样（`1D/3D/1W/1M/7m/8m`） |
| **微信机器人** | `bot/ilink.py`、`bot/agent.py`、`bot/tools.py` | 微信 ClawBot iLink 长轮询收发图文、Fernet 加密凭证、零直接写库 + 2 位短码二次确认（`pending_confirmations`） |
| **指标与 AI 复盘** | `indicators/builtin.py`、`indicators/chart_renderer.py`、`review/` | 多实例叠加指标（双布林/MA/EMA/MACD/ATR/HV/BBW）、暗色高清 PNG 出图、双槽动态模型路由与思考强度、裸 K 特征 |
| **扩展插件** | `plugins/`、`plugins/builtin/shortline_feed/` | 热插拔 `DatasetPlugin` 框架、核心表写保护、短线情绪/连板/龙虎榜数据集插件 |
| **Web 看盘终端** | `web/` | 离线暗色 TradingView 看盘界面：自选看盘、市场情绪、案例知识库、公式实验室、系统管理 |
| **案例库与 Wind MCP** | `cases/`、`review/skills.py`、`review/mcp_intel.py` | 个人复盘案例库（冻结特征与截图 + 相似度检索）、外部 `SKILL.md` 方法论、只读 Wind MCP 公告排雷 |
| **公式引擎与同花顺** | `indicators/dsl.py`、`indicators/alert_scheduler.py`、`plugins/builtin/ths_watchlist/` | 无 `eval/exec` 的手写递归下降公式 DSL、`8m` 等自定义周期收线预警、同花顺云端自选单向软停用同步 |

---

## 2. 核心功能模块详解

### 2.1 统一证券标识、市场规则与三层物理数据隔离
- **统一联合主键（`core/symbols.py`）**：系统内部全面采用 `(code, exchange)` 联合键（`code` 严格 6 位数字，`exchange` 限定 `SH` / `SZ` / `BJ` / `CSI` / `SI`），辅以 `asset_type`、`board`（`main`/`chinext`/`star`/`bse`）与 `trade_date`（`YYYYMMDD`）。
  - 彻底禁止在 Parquet 行情湖中存储 `ts_code` 列；
  - 第三方题材/概念代码通过 `ThemeSymbol(source, theme_id)` 独立隔离，杜绝与股票代码碰撞；
  - 对无交易所提示的歧义号段（如 `000xxx`、`801xxx`、`85xxxx`）强制报错拦截。
- **A 股交易规则引擎（`markets/cn_a.py`）**：与 `ingest/local_calc.py` 共享单一真源，全程使用 `Decimal` 精确计算涨跌停价并内置新股无涨跌幅限制窗口：
  - **新股不设涨跌幅限制窗口（最高优先级）**：沪深全面注册制主板（`2023-04-10` 起上市）/ 创业板（`2020-08-24` 起）/ 科创板上市 **前 5 个交易日** 不设涨跌幅限制；北交所 **上市首日** 不设涨跌幅限制（次日起 ±30%）；核准制历史旧主板无 5 日无限制期。无限制期内自动返回 `no_limit=True`，不生成假涨跌停价、不误计连板或一字板拦截；
  - **常规涨跌幅优先级与舍入精度**：北交 ±30%（涨停 `ROUND_DOWN` / 跌停 `ROUND_UP`）> 科创/创业板含 ST ±20% > 未股改 S 股 ±5% > 沪深主板风险警示 ST/`*ST`（**`2026-07-06` 前 ±5%，`2026-07-06` 起 ±10%**）> 沪深主板普通股 ±10%（沪深四舍五入至分 `ROUND_HALF_UP`），同时提供一字板不可买入判定（`is_t1_buyable`）。
- **三层物理数据隔离**：
  - **Tier 1（行情湖 `data/raw/` + `db/catalog.duckdb`）**：仅 `bigb-batch` 拥有写权限，`bigb-api` 强制 `:ro` 只读挂载。
  - **Tier 2（外部只读情报 Wind MCP）**：仅用户显式要求公告/财报排雷时调用，带 `[W1]` 溯源引用，永不写入 `data/raw/`。
  - **Tier 3（PostgreSQL 业务单库）**：自选、计划、审计日志、告警历史、待确认提案、自定义指标、预设、案例库、会话与 LLM 审计统一落库，全部 DDL 走编号迁移脚本。

---

### 2.2 多源行情湖、Pro/Free 双线切换与对齐闸门（`ingest/`）
- **7 大多源适配器**：内置 Tushare（Pro/Free 双档）、通达信 `pytdx`（并发测速 + 分钟线分页拼接）、BaoStock（历史 ST 标识与免费指数回退）、东方财富（免费档资金流隔离）、本地 L2 归档流式微结构切片、东方财富 Choice（自动登出防互踢）以及外部 MCP 适配器（单次限 100 股防全市场刷取）。
- **Pro / Free 双线无缝运行**：
  - `pro` 档：全量 Tushare Pro 同步 + 本地公式交叉核验 `stk_limit`（自动跳过新股无涨跌幅限制日）+ 资金流写 `data/raw/moneyflow/`；
  - `free` 档：自动切换本地精确涨跌停公式（涵盖沪深北交易所精度规则、2026-07-06 主板 ST 5%→10% 切换与新股无涨跌幅窗口跳过，与 Pro 100% 齐平）、`stock_basic` 增量合并保留退市股、通达信/BaoStock 免费指数、东财资金流物理隔离写入 `data/raw/moneyflow_em/`。
- **`adj_factor` 对齐闸门与每小时滴灌（`drip-sync`）**：
  - `daily_kline` 与 `adj_factor` 必须同源；每日盘后选股前强制过对齐闸门（覆盖率与最新日期校验），未齐平立即拦截选股防止复权漂移；
  - 免费档断更缺口由 `crontab.batch` 每小时 `:10` 自动执行 `bigb ingest drip-sync` 逐日补齐，已对齐时 0 秒空转。
- **数据质量日报与短线日频快照**：自动检测分区行数 ±3% 异常波动、空值率与复权覆盖率，并写出 `workspace/batch_status.json` 供 18:40 截止巡检使用；每日盘后同步落盘不可回补的短线盘口与情绪日频数据。

---

### 2.3 严格因果 Point-in-Time 读取与动态前复权（`core/pit_reader.py`）
- **物理分区剪枝 + SQL `<= as_of_date` 双重防泄漏**：所有选股、打分、复盘与回测特征均通过 `PointInTimeReader` 在目标日期 `T` 视角读取，绝不接触 `> T` 的任何行情、复权因子、更名记录或行业成分变更。
- **三种价格模式**：`raw`（原始不复权，用于涨跌停与一字板校验）、`hfq`（后复权）、`dynamic_qfq`（以 `T` 日及以前最新复权因子为基准动态折算的前复权，解决长期停牌缺当日因子问题，彻底杜绝静态前复权表与未来信息泄漏）。
- **低内存引擎设计**：DuckDB 与 Polars 协同列裁剪，适配 8GB NAS 内存预算；架构守卫单测持续验证 `OutcomeReader` 仅允许被 `eval_lab/` 导入。

---

### 2.4 因果选股引擎、大盘 Regime 与多策略排序（`signal/` & `ranker/`）
- **Dual V2 双引擎选股策略（`signal/dual_v2.py`）**：
  - **A2 右侧低位点火引擎**：在中证 1000 站上 MA20 门控下，捕捉低位量价启动与排他性 `ema20_vol_only` 放量突破；
  - **B2 左侧超跌共振引擎**：在中证 1000 近 20 日跌幅 ≤ -8% 门控下捕捉超跌资金共振，内置严格 5 日 S4 去重避免连续重复发信号；
  - **E2 / U2 双退出计划**：内置主力平衡（E2）与骑牛趋势（U2）两套风控退出参数（止损、+20% 移动锁利、20 日时间止损与竞价跳空保护带）。
- **VPA 月线量价结构策略（`signal/vpa_monthly.py`）**：基于沪深300/中证500/中证1000 等权合成指数与两市量比三态判定，支持 `bull-only`（方案甲）与 `hybrid`（方案乙）双模式，结合威科夫阳阴量比 `ud_20/ud_60`、VCP 波动收缩与单行业分散上限。
- **因果 K 线裸 K 形态（`signal/bar_patterns.py`）**：自动识别看涨 Pinbar、看涨吞没、20 日突破、250 日区间分位及右侧 `k` 根滞后确认的严格因果波段供需位。
- **大盘强弱风控与排序（`ranker/`）**：
  - `RegimeSwitch`：当全市场站上 MA20 宽度低于阈值或基准指数走弱时，触发谨慎减仓（1~3 只）或 **弱市熔断（输出 0 只，强制空仓保护）**；
  - 排序器支持白盒四重门槛打分（`whitebox`）、多因子记分卡（`scorecard`）与 21 维因果特征 `LightGBM` 排序器（缺失依赖时自动降级 `HistGradientBoostingClassifier`）。

---

### 2.5 事后归因、Walk-Forward 与离线审阅工作台（`eval_lab/` & `workbench/`）
- **事后收益追踪（`eval_lab/outcomes.py`）**：严格按 T+1 集合竞价开盘买入基准、校验一字板不可买与历史 ST，计算多窗口超额收益与横截面 Top 20% 胜率标签。
- **因子归因与样本外滚动验证**：支持 Spearman Rank-IC、精确 Cliff's Delta 效应量归因，以及带 Purge 隔离窗口（阻断跨季标签泄漏）的季度 Walk-Forward 滚动回测。
- **离线人工审阅与经验蒸馏工作台（`bigb workbench start`）**：可视化复盘 2022–2025 分层抽样案例，支持人工标注最佳卖点与标签，自动蒸馏筛选规则并在严格隔离的 2026 黑盒样本上执行样本外验证。

---

### 2.6 全周期重采样、多实例叠加指标与暗色高清出图（`indicators/`）
- **全周期重采样（`indicators/resampler.py`）**：严格遵循“先动态复权、后聚合重采样”；支持 `1D`、`3D`、`1W`、`1M` 以及 A 股 240 分钟精确对齐（跳过午休、15:00 尾桶不跨日）的 `5m / 7m / 8m / 15m / 30m / 60m` 自定义分钟周期；自动计算标准振幅（`AMP`）与双换手率（名义换手 `TR`、自由流通换手 `TRF`）。
- **10 大多实例内置指标（`indicators/builtin.py`）**：支持同一模板无限实例叠加（例如同时画 `BOLL(20, 1.0)` 与 `BOLL(20, 2.0)` 双布林带）：
  - 主图默认：`BOLL`、`MA`、`EMA`
  - 副图默认：`ATR`、`ATR_PCT`、`HV`（年化历史波动率）、`BBW`（布林带宽）、`AMP`（振幅）、`TR`（换手率）、`TRF`（自由流通换手率）
  - 数据库默认预置 `default_dual_boll` 预设（双布林 + MA5 + EMA20 + 副图 ATR_PCT14）。
- **暗色高清 PNG 出图（`indicators/chart_renderer.py`）**：无头多线程安全 `Agg` 引擎生成适配手机端与微信发送的暗色专业 K 线图，自动剔除休市断层、加载中文字体、绘制双布林半透明通道、买区色带、突破线与止损右侧价签。

---

### 2.7 暗色 TradingView Web 终端（`web/` & `api/`）
零前端构建工具、完全离线可用（内置 TradingView Lightweight Charts 静态脚本），提供 **5 大视图**：
1. **看盘终端（Terminal）**：左侧自选分组与快捷搜索、中部暗色多周期 K 线与多实例指标预设切换、主图实时绘制买区/突破/止损水平线、右侧个股档案与 AI 复盘/Wind 排雷/一键存为经典案例面板。
2. **短线情绪（Sentiment）**：展示短线插件采集的市场情绪、连板天梯、炸板池、题材热点与龙虎榜，点击任意标的直接跳转看盘终端。
3. **案例知识库（Cases）**：浏览、编辑、搜索历史经典复盘案例，一键匹配相似走势并展开纯客观特征横向对比表与冻结高清截图。
4. **DSL 指标实验室（DSL Lab）**：编写或用自然语言让 AI 翻译安全指标公式，实时在指定标的和周期（含 `8m`）上试跑绘图与查看触发信号，保存为自定义指标并开关周期收线预警。
5. **系统与通道（System）**：查看系统健康/内存/数据湖状态、插件运行状态、微信 ClawBot 在线扫码绑定、同花顺 Cookie 加密保存与一键单向安全同步、自选修改审计日志与历史告警记录。

**安全防线（`api/auth.py`）**：
- 默认开启 `PrivateNetworkGuardMiddleware`（`web_public_enabled=false` 时拒绝一切公网 IP，仅放行回环与局域网/Docker 私有段）；
- Bearer Token + `HttpOnly` Cookie 双通道 HS256 JWT 鉴权（默认 7 天有效期）；
- 按来访 IP 滑动窗口防暴力破解登录限流（5 分钟内最多 10 次失败）。

---

### 2.8 零 `eval` 安全公式 DSL 引擎与自定义周期预警（`indicators/dsl.py` & `alert_scheduler.py`）
- **三层安全防御**：源码长度上限 `4096` 字符、语句上限 `64` 条、嵌套深度上限 `16`、滚动窗口上限 `2000`；彻底禁止 `eval` / `exec` / Python `ast` 执行，词法阶段即拦截点号属性访问与双下划线魔术名。
- **内置行情序列（9 个只读序列）**：`O`, `H`, `L`, `C`, `V`, `AMT`, `AMP`, `TR`, `TRF`。
- **白名单纯因果函数（18 个）**：`MA`, `EMA`, `SMA`, `REF`, `HHV`, `LLV`, `STD`, `ATR`, `RSI`, `MACD`, `BOLL`, `CROSS`, `COUNT`, `BARSLAST`, `IF`, `ABS`, `MAX`, `MIN`。
- **绘图与信号指令**：`PLOT(expr, "名称", color="#2962ff")` 与 `SIGNAL(cond_expr, "触发标签")`。
- **AI 自然语言转公式**：支持输入中文交易条件由 LLM 翻译为 DSL，后端**强制通过安全编译器校验**后才返回前端。
- **自定义周期收线预警调度（`alert_scheduler.py`）**：精准对齐如 `8m` 等周期收线时刻（跳过午休、15:00 尾桶截断），仅对最新收线根判断信号，配合 `(code, exchange, indicator_id, bar_close_key)` 幂等防重并自动写库与发 Bark 告警。

---

### 2.9 极轻盘中盯盘与死信守护（`monitor/`）
- **独立轻量容器**：常驻内存 ~65MB（硬顶 `192m`），架构守卫禁止引入 DuckDB/Polars/PyArrow/ML 等重依赖。
- **双源自动容灾与跨午夜切换**：默认东财实时行情主源，超时或异常自动无缝切通达信 `pytdx` 备源（另预留局域网 QMT/NUC 桥接与 TradingView Webhook 适配器）；支持跨日自动重载交易日历 `holidays.json` 与自选计划 `manual_watch.json`。
- **多维度盘中条件评估**：集合竞价开盘涨跌幅过滤、回踩买区（`buy_zone_low ~ buy_zone_high`）、放量突破（`breakout_price` + 盘中量比 + 站上分时均价 VWAP）、跌破止损（`stop_loss_price`）；内置同标的同事件冷却防刷屏（默认 300 秒）。
- **双重死信看门狗（`monitor/watchdog.py`）**：
  - 交易时段每 5 分钟巡检 `monitor_heartbeat.json`，心跳中断超过 5 分钟立即发 Bark 强告警；
  - 每个交易日 `18:40` 巡检 `batch_status.json`，盘后日更未完成立即告警。

---

### 2.10 双槽 AI 复盘、热插拔 Skill 与只读 Wind MCP（`review/`）
- **双槽动态模型路由（`review/llm_client.py`）**：拆分为对话槽（`chat_llm`）与多模态视觉复盘槽（`vision_llm`），兼容 Google Gemini 与 OpenAI 接口；支持动态拉取模型列表、思考强度（`thinking_level` / `thinking_budget`）按需切换、单通道独立可选代理 `proxy_url`、每日 Token 预算警戒（默认 50 万）与全量工具调用审计（`llm_tool_audit_log`）。
- **事实与评论两段物理隔离 + 防幻觉数值护栏**：
  - 复盘报告先输出纯程序计算的 **“客观行情与裸 K 特征事实段（0% AI）”**，再输出 **“AI 综合解读段”**；
  - AI 给出的买区、突破与止损价计划强制经过 `core/validators.py` 四重护栏校验（价格拓扑顺序、现价偏离、ATR 与 4 类股性原型动态止损上限），异常自动回退确定性兜底计划。
- **热插拔 AI 方法论（`review/skills.py`）**：将带 YAML frontmatter 的 `SKILL.md` 放入 `$BIGB_HOME/skills/<名称>/SKILL.md`，**免重启即时热生效**；平时仅向模型暴露轻量索引，对话或复盘触发关键词（如“用威科夫看 000001”）时按需注入完整 SOP。
- **只读 Wind MCP 排雷外挂（`review/mcp_intel.py`）**：默认关闭，仅当用户显式说出“用 wind”或明确财报/减持/问询函排雷意图时触发，输出带 `[W1]` 编号的溯源引用，绝不污染本地行情湖。

---

### 2.11 个人经典复盘案例知识库（`cases/`）
- **版本化扩展 Schema（`v1` JSONB）**：无需频繁改表结构即可记录买入逻辑、退出复盘、情绪标签与自定义字段。
- **客观快照冻结**：收藏案例瞬间通过 `PointInTimeReader` 冻结当时 75 日预热窗口计算出的纯客观特征快照（0% AI 参与），并同步生成并保存一张暗色高清 PNG K 线截图至 `workspace/case_charts/<case_id>.png`。
- **相似案例匹配与横向对比**：剔除绝对股价差异，按归一化量价与波动率特征加权计算相似度，返回最相近的历史实战案例及纯客观原值对比表。

---

### 2.12 微信 ClawBot iLink 与短码二次确认（`bot/`）
- **官方 iLink 长轮询协议（`bot/ilink.py`）**：支持终端与 Web 端扫码绑定、凭证 Fernet 加密存储、长轮询收发文字与 K 线 PNG 图片。
- **写操作零误触安全架构（`bot/agent.py` & `bot/tools.py`）**：
  - 向 LLM 暴露的全部工具均为 **只读查询或提案生成**，不存在任何直接修改 PostgreSQL 的 LLM 工具；
  - 涉及增删改自选、调整买卖点/止损价、收藏案例等写操作时，先落表 `pending_confirmations` 生成 **2 位随机短码** 与变更对比摘要（每用户最多 3 条活跃提案，5 分钟 TTL 自动过期）；
  - 用户回复 `确认 37`（仅 1 条待确认时可直接回复 `确认`）或 `取消 37` 时，绕过 LLM 走 **100% 确定性零模型路径** 校验并落库，同时原子导出最新 `workspace/manual_watch.json` 给盘中盯盘生效。

---

### 2.13 热插拔插件框架与同花顺单向安全同步（`plugins/`）
- **外部 `DatasetPlugin` 扩展框架**：在 `$BIGB_HOME/plugins/<name>/plugin.py` 实现协议类并在 `sources.toml` 开启，框架自动完成 `(code, exchange)` 标准化、日期校验、主键去重、Zstd Parquet 原子写入与 `catalog.duckdb` 注册，并自动通过 `GET /api/v1/datasets/{name}` 对外提供查询。内置核心表写保护，严禁插件覆盖 `daily_kline` / `adj_factor` 等权威核心表。
- **内置短线 5 数据集插件（`shortline_feed`）**：支持采集 `market_sentiment`、`limit_ladder`、`limit_broken`、`theme_sector`、`lhb_detail`。
- **同花顺云端自选单向安全同步（`ths_watchlist`）**：
  - Cookie 经 Fernet 加密存储于 `ths_sync_state`；
  - **软停用不删备注原则**：同花顺新增标的自动增量同步入 `watch_items`；若你在同花顺客户端删掉了某只股票，同步任务**绝不物理删除**本地记录，仅标记 `ths_removed = true` 并软停用盯盘，完整保留你亲手写的 `user_note`、`ai_note` 与历史止损价位；Cookie 过期时自动推送 Bark 告警。

### 2.14 Level-2 逐笔成交转置存储、母单还原与微观分析（`l2/`）
- **冷热分离双层架构**：适配海量历史逐笔 `.7z` 压缩包（默认截取 `2018-01-01` 至今，支持 `.7z`/`.zip`/`.tar.gz`/日期目录）：
  - **热层日频微观特征表（`l2_daily_micro`，落 `$BIGB_HOME/data/raw/`）**：按日分区约 750 MB/8 年，包含真实母单大单/特大单主动净流（20 万 / 100 万阈值）、四象限被动大单承接/压盘与双边全口径大单净吸筹（自动抵消大单互殴）、激进抢筹扫单 vs 折价砸盘占比、早盘/尾盘 30 分钟资金拆解、VWAP 偏离度与集合竞价量额；可选同步落 `l2_bar_1m`；
  - **冷层按股/年排序 Zstd Parquet 明细库（`<store_dir>/<EXCHANGE>/<CODE>/<YYYY>.parquet`，落 NAS 大容量机械盘池）**：**仅保存关注名单内股票**（自选表 + 历史策略精选，`bigb l2 export-symbols` 生成，只增不减），查单只股票数月/数年逐笔不再解压任何 `.7z`，Zstd 压缩比约 4.5~5×；新加入名单的股票用 `bigb l2 backfill` 从原始 `.7z` 只解压该股 CSV 补提历史（**原始 `.7z` 必须长期保留**）；支持 `bigb l2 build-duckdb-view` 生成 DuckDB 视图库（`l2_ticks`）供 DataGrip 直接写 SQL。
- **两代多年代 CSV 自动兼容与三级母单还原**：
  - 自动识别 2021–2025 预关联委托增强格式（UTF-8-BOM，真实元价格 + `BuyOrderVolume`/`SaleOrderVolume`/`BuyOrderPrice`/`SaleOrderPrice`）与早期原始中文表头格式（自动探测 GB18030/UTF-8、×10000 整数价还原、深市 `C` 撤单剥离统计）；全程标准化为 `(code, exchange)`，严禁 `ts_code` 落盘；
  - 按 `order_vol`（真实母单委托量）→ `order_id_sum`（同委托号已成交聚合）→ `tick_amt`（单笔降级）三级精确还原真实大单/特大单，防止拆单扫货被误判为小单；
  - 已知列显式类型读入（杀掉“前几行是整数价就把整列判成整型、静默丢弃小数价”的隐患），`TranID` 缺失/重复时自动改用原始行号；日频表输出 `l2_rows_raw` / `l2_rows_dropped` / `l2_tran_id_fallback` 质检字段。
- **按「剩余性能 × 70%」硬顶调度的断点续跑 ETL**：
  - 启动时测定空闲 CPU（核数 − 1 分钟负载，兼容容器 `cpu.max`）与剩余内存（Linux `MemAvailable` / macOS `vm_stat` / 容器 cgroup 取最小），乘以 70% 锁定线程数与内存硬顶，并同步限制 `POLARS_MAX_THREADS`；可用 `--workers` / `--mem-budget` / `--resource-fraction` 覆盖；
  - 多线程并发解析，每只股票开工前向内存闸门申请额度；逐笔暂存缓冲达到硬顶 15% 即按桶落盘，内存中永不堆积整天全市场逐笔；年度归并按「行数 × 字节 × 峰值系数」装箱分批；
  - 单只股票文件损坏只记入 `failed_stocks`，失败比例超过 5% 才判定当天失败并下次重试；断点按「日期 × 输出类型（micro / ticks / bars_1m）」分别记录，补提使用独立断点文件。
- **查询与插件**：`L2TickStore` 提供毫秒级逐笔检索、分价筹码分布（Volume Profile + POC + 70% 价值区）与主力大单攻击时间轴，并内置 `L2MicroDatasetPlugin`（`l2_micro`）接入盘后插件流水线。

---

## 3. PostgreSQL 业务单库核心表一览

| 表 / 视图名 | 核心职责 |
| :--- | :--- |
| `stocks_dim` | 全市场股票基础维表（联合主键 `(code, exchange)`、生成列 `full_code`、申万 L1、行业、地域、板块、上市状态） |
| `watch_items` | 自选股与交易计划主表（内置 `CHECK` 约束防非法止损与倒挂买区，支持手动/同花顺/AI/微信来源标记） |
| `v_watch_items` | 自选宽视图（自动关联 `stocks_dim` 展示中文名、申万行业、省市与板块，推荐 DataGrip 日常直查） |
| `watch_audit_log` | 触发器 `trg_watch_items_audit` 自动维护的自选变更前后 JSONB 快照审计表（记录 `web`/`wechat`/`ths`/`datagrip`/`api`/`cli` 操作者） |
| `alert_history` | 盘中盯盘与周期收线预警触发历史归档 |
| `pending_confirmations` | AI / 微信写操作 2 位短码待确认提案表（含 TTL 过期与防冲突部分唯一索引） |
| `custom_indicators` | 用户保存的安全公式 DSL 自定义指标与周期预警开关 |
| `chart_presets` | K 线图多实例指标预设（内置 `default_dual_boll` 默认双布林预设） |
| `case_knowledge_base` | 个人经典复盘案例库（`v1` 结构化 JSONB + 冻结客观特征快照 + 图表路径） |
| `ths_sync_state` | 同花顺单向同步状态与加密 Cookie 存储 |
| `auth_sessions` | Web 终端登录会话审计记录 |
| `llm_tool_audit_log` | LLM 工具调用与 Token/耗时审计日志 |

---

## 4. 统一命令行（`bigb` CLI）速查手册

```bash
# === 1. 数据采集、双线维护与质量巡检 ===
bigb ingest plan --start-date 2022-01-01             # 预览待同步日期与任务计划
bigb ingest sync --start-date 2026-12-01             # 执行增量同步（自动遵循 pro/free 档位）
bigb ingest sync-st                                  # 同步 BaoStock 历史 ST 标识
bigb ingest drip-sync [--max-days 1]                 # 免费档每小时缺口滴灌补数
bigb ingest quality-report [--notify]                # 生成数据质量日报与健康状态
bigb ingest shortline-daily                          # 采集不可回补短线日频快照
bigb ingest migrate-seed --source-dir ...            # 历史旧库无损迁移至统一 Schema

# === 2. 因果选股、排序、复盘与盘后总链 ===
bigb signal run --date 20261204                      # 运行基础信号引擎
bigb signal dual-v2 --date 20261204 --exit-mode E2   # 运行 Dual V2 双引擎选股
bigb signal vpa-monthly --date 20261130 --mode hybrid # 运行 VPA 月线策略
bigb rank run --date 20261204                        # 执行大盘 Regime 风控与排序打分
bigb review run --date 20261204                      # 执行每日精选 AI 多模态复盘与出图
bigb batch evening                                   # 一键运行完整盘后链（含对齐闸门）

# === 3. 事后评估与离线审阅工作台 ===
bigb eval backfill --start-date 2024-01-02           # 回填事后收益与超额标签
bigb eval report                                     # 生成归因与 Walk-Forward 报告
bigb workbench build / start / distill               # 构建、启动离线工作台与蒸馏规则

# === 4. 极轻盘中盯盘与死信守护 ===
bigb monitor start                                   # 启动盘中常驻极轻盯盘
bigb monitor export-holidays                         # 导出休市日 JSON 给盯盘容器
bigb monitor check-health --heartbeat                # 巡检盘中盯盘 5 分钟心跳死信
bigb monitor check-health --deadline                 # 巡检 18:40 盘后批次完成截止状态

# === 5. PostgreSQL、Web API、图表与公式 DSL ===
bigb db migrate                                      # 执行版本化 PG 建表/升级迁移
bigb db sync-dim                                     # 从 Parquet 湖导入股票维表到 PG
bigb api start --host 0.0.0.0 --port 18930           # 启动 FastAPI + 暗色 Web 终端
bigb chart render SZ 000001 --tf 8m --out /tmp/a.png # 命令行渲染高清暗色 K 线 PNG
bigb indicators eval-dsl --symbol 000001.SZ --formula 'M20 := MA(C, 20); PLOT(M20, "MA20");'

# === 6. 插件、微信 ClawBot 与同花顺同步 ===
bigb plugin list --check-health                      # 查看已发现插件与健康检查
bigb plugin run shortline_feed --date 20261204       # 手动运行指定数据集插件
bigb bot ilink-poc                                   # 微信 ClawBot 扫码/图文/短码联调
bigb bot start                                       # 启动微信长轮询 AI 助手服务
bigb ths poc                                         # 同花顺云端自选只读连通性测试
bigb ths sync                                        # 执行同花顺单向软停用安全同步

# === 7. Level-2 逐笔成交转置、聚合与毫秒查询（默认占用剩余性能 70%）===
bigb l2 export-symbols --out $BIGB_HOME/config/l2_symbols.txt   # 自选 + 历史精选→名单（只增不减）
bigb l2 etl --source-dir /path/to/l2_7z --store-dir /path/to/l2_by_stock \
  --symbols-file $BIGB_HOME/config/l2_symbols.txt --start-date 2018-01-01   # 全市场日频表 + 名单逐笔
bigb l2 backfill --source-dir /path/to/l2_7z --store-dir /path/to/l2_by_stock --symbols 000001.SZ,300750.SZ
bigb l2 compact --store-dir /path/to/l2_by_stock --year 2025   # 单独触发指定年份分桶归并
bigb l2 build-duckdb-view --store-dir /path/to/l2_by_stock --db-path /path/to/l2_ticks.duckdb
bigb l2 query 600732.SH --store-dir /path/to/l2_by_stock --start-date 20250102 --min-parent 1000000
bigb l2 profile 600732.SH --store-dir /path/to/l2_by_stock --start-date 20250102 --bins 24
bigb l2 whales 600732.SH --store-dir /path/to/l2_by_stock --date 20250102 --min-parent 1000000
```

---

## 5. 核心 REST API 接口分组一览

除 `/api/v1/health` 与 `/api/v1/auth/login` 外，其余接口均强制要求 JWT 鉴权并通过内网 IP 守卫：

- **认证与系统**：`GET /api/v1/health`、`POST /api/v1/auth/login`、`POST /api/v1/auth/logout`、`GET /api/v1/system/status`、`GET /api/v1/system/plugins`
- **行情、标的与出图**：`GET /api/v1/stocks/search`、`GET /api/v1/stocks/{exchange}/{code}/profile`、`GET /api/v1/bars/{exchange}/{code}`、`GET /api/v1/bars/{exchange}/{code}/chart.png`、`GET /api/v1/datasets/{name}`
- **自选、审计与告警**：`GET/POST /api/v1/watchlist`、`PATCH/DELETE /api/v1/watchlist/{exchange}/{code}`、`POST /api/v1/watchlist/export`、`POST /api/v1/watchlist/import-preview`、`GET /api/v1/watchlist/audit`、`GET /api/v1/alerts/history`
- **指标预设与安全公式 DSL**：`GET/POST/DELETE /api/v1/chart-presets`、`POST /api/v1/indicators/run`、`POST /api/v1/indicators/dsl/run`、`POST /api/v1/indicators/dsl/translate`、`GET/POST/DELETE /api/v1/indicators/custom`
- **AI 复盘、Skill 与 Wind 排雷**：`GET /api/v1/llm/models`、`GET /api/v1/skills`、`POST /api/v1/ai/review/{exchange}/{code}`、`POST /api/v1/ai/wind-check`
- **个人案例知识库**：`GET/POST /api/v1/cases`、`GET/PATCH/DELETE /api/v1/cases/{case_id}`、`POST /api/v1/cases/match-similar`、`POST /api/v1/cases/compare`
- **通道管理（微信 & 同花顺）**：`GET /api/v1/channels/wechat/status`、`POST /api/v1/channels/wechat/qrcode`、`POST /api/v1/channels/wechat/qrcode/poll`、`GET /api/v1/channels/ths/status`、`POST /api/v1/channels/ths/cookie`、`POST /api/v1/channels/ths/sync`
