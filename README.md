# bigb_stock

一个自部署的 A 股本地行情库、看盘终端、盘中盯盘与复盘工具，主要面向家用 NAS（实测跑在飞牛 fnOS、i3-8100 / 8GB 内存上），也可以在 macOS / Linux 本地直接运行。

最初写这个项目是为了解决几个自己看盘和回测时的麻烦：
- 静态前复权表一除权历史数据就变，干脆只落原始行情和复权因子，查询时按日期动态算前复权；
- 8GB 内存的小 NAS 跑不起太重的栈，就把极轻的盘中盯盘、Web 网关、PostgreSQL 和盘后批处理拆成 4 个独立容器；
- 想在网页和微信里用 AI 辅助复盘，但不放心让模型直接改自选或瞎编数据，所以客观数据和 AI 解读分开展示，所有写库操作走短码二次确认。

## 主要功能

- **行情数据与动态复权**：按 `(code, exchange)` 存分区 Parquet（Zstd 压缩）+ DuckDB 索引，支持 Tushare Pro / Free 双模式（Free 档自动用本地公式算涨跌停，资金流独立存 `moneyflow_em/`）、通达信 1 分钟线增量落盘，以及一套 Level-2 逐笔大单聚合适配脚本。
- **暗色 Web 看盘终端**：基于 FastAPI + 原生 ES Module + 离线 TradingView Lightweight Charts，包含自选看盘、案例库、市场情绪、公式实验室、系统管理 5 个页面；支持 `1D / 3D / 1W / 1M / 5m / 8m` 重采样、双布林 / 多均线 / A 股 MACD 指标样式自定义（同步导出高清 PNG）、Canvas 交互画线和尺子测距（带 OHLC 吸附）。
- **选股与自定义公式**：内置 Dual V2 和 VPA 月线策略、大盘强弱过滤与白盒 / LightGBM 打分；公式引擎是手写的递归下降解析器（不走 `eval` / `exec`），支持自定义周期（比如 `8m`）收线预警。
- **轻量盘中盯盘**：单独的 `bigb-monitor` 容器（常驻约 65MB 内存，不装 DuckDB/Polars），东财和通达信行情自动切换，触价/掉线走 Bark 或飞书推送。
- **AI 复盘与微信机器人**：支持接入 Gemini / OpenAI 兼容接口（可分别指定对话和看图模型），按需挂载只读 Wind MCP 查公告；`bigb-api` 内置微信 ClawBot（iLink）长轮询，扫码后可直接在微信里查股、收高清 K 线图、通过短码确认修改自选。
- **插件与同花顺同步**：支持在外部目录放自定义数据集插件和复盘 `SKILL.md`；支持同花顺云端自选单向同步（云端删掉只做软停用，不删本地历史备注和价位）。

## 架构简述

代码仓和运行数据严格分两个目录，本仓库只放代码和配置模板，密钥、行情、数据库全放在独立的 `BIGB_HOME` 里。

```mermaid
flowchart TD
    Web["Web 看盘终端 (:18930)"] --> API
    WeChat["微信 ClawBot"] <--> API

    subgraph NAS["NAS 4 容器 (8GB RAM)"]
        API["bigb-api (1G)<br/>FastAPI / Web / AI / 微信 Bot"]
        Batch["bigb-batch (3G)<br/>定时同步 / 选股 / 备份"]
        Monitor["bigb-monitor (192M)<br/>盘中盯盘"]
        PG["bigb-pg (512M)<br/>PostgreSQL 16"]
    end

    subgraph Data["BIGB_HOME 本地卷"]
        Lake["Parquet + DuckDB 行情库"]
        PGData["pgdata + 每日热备"]
        Shared["config/secrets.env + workspace"]
    end

    API -->|":ro 只读"| Lake
    API --> PG
    Batch --> Lake
    Batch --> PG
    Monitor --> Shared
    PG --> PGData
```

几个核心约束：
- 所有 Token / 密码统一放在 `$BIGB_HOME/config/secrets.env`（`chmod 600`），日志自动脱敏。
- `bigb-api` 只读挂载行情目录（`:ro`），所有数据库表变更走 `storage_pg/migrations/` 迁移脚本。
- `pgdata/` 和 `db/catalog.duckdb` 必须放在 NAS 本地磁盘卷，不要跨 SMB/NFS 挂载。

## 快速上手

### 1. NAS / Docker 部署

```bash
# 初始化运行目录（建议放在 NAS 本地卷）
export BIGB_HOME=/vol2/bigb_stock
mkdir -p "${BIGB_HOME}"/{config,data/raw,db,pgdata,plugins,skills,workspace/trade_plans,workspace/backups/pg,workspace/backups/offsite,workspace/stock_profiles,workspace/intel_cache,workspace/case_charts,artifacts,logs}

# 复制配置模板并按需修改
cp config/secrets.env.example "${BIGB_HOME}/config/secrets.env" && chmod 600 "${BIGB_HOME}/config/secrets.env"
cp config/settings.example.toml "${BIGB_HOME}/config/settings.toml"
cp config/sources.example.toml "${BIGB_HOME}/config/sources.toml"
cp config/mcp_servers.example.toml "${BIGB_HOME}/config/mcp_servers.toml"

# 填写部署环境变量（不要提交到 Git）
cat > deploy/.env <<'EOF'
BIGB_HOME=/vol2/bigb_stock
BIGB_API_BIND_IP=<你的NAS局域网IP>
BIGB_PG_BIND_IP=127.0.0.1
EOF

# 启动 4 容器并同步股票维表
cd deploy && docker compose up -d --build
docker exec bigb-api bigb db sync-dim

# 如需接入微信机器人，扫码绑定
docker exec -it bigb-api bigb bot ilink-poc
```

### 2. macOS / Linux 本地开发

```bash
uv sync --python 3.12 --all-extras --frozen
.venv/bin/pytest -q
.venv/bin/ruff check src tests
for f in web/js/*.js; do node --check "$f" || exit 1; done
```

## 目录结构

```text
bigb_stock/
├── config/            # 配置模板（secrets.env / settings / sources / mcp）
├── deploy/            # Docker Compose、3 个 Dockerfile 与 crontab
├── docs/              # 功能、部署、配置文档
├── scripts/           # PostgreSQL 本地热备与加密异地备份脚本
├── web/               # 暗色前端（原生 ES Module + 离线 TradingView 图表）
├── src/bigb_stock/
│   ├── core/          # 配置、脱敏、证券标识、交易日历、动态复权 PIT 读取
│   ├── markets/       # A 股涨跌停与板块规则
│   ├── ingest/        # 多源行情同步（Tushare / TDX / BaoStock / 东财等）
│   ├── l2/            # Level-2 逐笔流式聚合与微观查询
│   ├── signal/        # Dual V2 / VPA 选股与裸 K 特征
│   ├── ranker/        # 大盘强弱过滤、白盒打分与 LightGBM 排序
│   ├── eval_lab/      # 事后收益追踪、归因与 Walk-Forward 验证
│   ├── indicators/    # 多周期重采样、内置指标、公式 DSL 与 PNG 出图
│   ├── review/        # 双槽 LLM 客户端、Skill 加载与 Wind MCP 公告查询
│   ├── monitor/       # 轻量盘中盯盘与心跳看门狗
│   ├── storage_pg/    # PostgreSQL 迁移与业务仓储
│   ├── api/           # FastAPI 接口与内网鉴权
│   ├── bot/           # 微信 iLink 客户端、离线二维码与短码确认执行器
│   ├── cases/         # 个人复盘案例库
│   ├── plugins/       # 插件框架、短线情绪与同花顺同步插件
│   ├── workbench/     # 离线选股审阅工作台
│   └── cli.py         # CLI 入口（bigb）
└── tests/             # 单元测试与架构守卫测试
```

## 更多文档

- [功能说明](docs/FEATURES.md) — 模块细节、公式 DSL 语法、CLI 与接口列表
- [在线行情接口参考](docs/REALTIME_APIS.md) — 实测可用的免费实时/分钟线接口、限制与避坑说明
- [部署与运维](docs/DEPLOYMENT.md) — 飞牛 NAS 完整安装步骤、定时任务、备份恢复与排错
- [配置参考](docs/CONFIGURATION.md) — 各配置项说明与不同硬件/账号档位示例
- [NAS 速查卡片](deploy/README_NAS.md) — 常用运维命令

## 许可与声明

- 代码基于 [MIT License](LICENSE) 开源。
- Web 图表使用了 [TradingView Lightweight Charts](https://github.com/tradingview/lightweight-charts)（Apache-2.0），前端页面与静态文件保留原始版权声明。
- 本项目仅作个人量化工程与复盘工具分享，不构成任何投资建议，第三方行情与模型输出请自行核实。
