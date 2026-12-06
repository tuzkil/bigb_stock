# bigb_stock 配置详解与推荐方案

本文档详细说明 `bigb_stock` 的全部配置文件结构、加载优先级、安全红线，并提供 **4 套可直接套用的场景化推荐配置**（飞牛 8GB NAS 主力档、零成本 Free 档、Mac 本地研发档、16GB 扩容调优档）。

---

## 1. 配置体系与加载优先级

`bigb_stock` 严格执行 **“敏感密钥与功能配置彻底分离”**：

| 文件位置（相对 `$BIGB_HOME`） | 权限要求 | 用途 | 能否提交 Git |
| :--- | :---: | :--- | :---: |
| `config/secrets.env` | `0600` | **唯一集中密钥文件**（全部 Token、API Key、密码、加密密钥） | **严禁提交** |
| `config/settings.toml` | `0644` | 主功能配置（路径、推送开关、模型参数、Web、策略、盯盘参数） | 仅提交 `.example.toml` |
| `config/sources.toml` | `0644` | 多源数据路由（Pro/Free 档位、批处理路由、实时主备源、插件开关） | 仅提交 `.example.toml` |
| `config/mcp_servers.toml` | `0644` | 外部只读情报 MCP 声明式接入（如 Wind MCP） | 仅提交 `.example.toml` |
| `config/stock_archetypes.toml` | `0644` | 4 类股性原型风控参数（可缺省，默认回退代码仓内置版本） | 代码仓有默认版 |
| `deploy/.env`（代码仓内本地） | `0600` | Docker Compose 宿主机路径与内网绑定 IP | **已在 `.gitignore` 忽略** |

### 读取优先级（从高到低）
1. **进程环境变量**（如 Docker Compose `environment:` 或命令行临时覆盖 `BIGB_TUSHARE_TIER=free`）
2. **`$BIGB_HOME/config/secrets.env`**（由 `BIGB_SECRETS_FILE` 可覆写路径）
3. **`$BIGB_HOME/config/*.toml`**（不存在时自动回退至同目录 `*.example.toml`）
4. **代码内置安全默认值**

> **安全自动脱敏机制**：加载 `secrets.env` 与 `AppConfig` 时，所有敏感键（包含 `TOKEN` / `SECRET` / `KEY` / `PASSWORD`）会自动注册到全局线程安全脱敏器 `SecretRedactor`，并挂载到 Loguru 全局 `patcher`，确保终端输出、日志文件与异常栈自动替换为 `***REDACTED***`。

---

## 2. 逐文件配置项详解

### 2.1 `secrets.env`（单点密钥文件）

模板见 [config/secrets.env.example](../config/secrets.env.example)。所有密钥均不应带有多余空格。

#### 必填密钥（NAS 生产上线最小集合）
| 变量名 | 用途说明 | 生成/获取方式 |
| :--- | :--- | :--- |
| `BIGB_TUSHARE_TOKEN` | Tushare 行情接口 Token（Pro/Free 均需填写） | Tushare 官网个人中心 |
| `BIGB_PG_USER` | PostgreSQL 用户名（默认 `bigb`） | 保持 `bigb` 即可 |
| `BIGB_PG_DB` | PostgreSQL 库名（默认 `bigb_stock`） | 保持 `bigb_stock` 即可 |
| `BIGB_PG_PASSWORD` | PostgreSQL 强密码（**勿含 `#` 或空格以防连接串歧义**） | `openssl rand -hex 20` |
| `BIGB_PG_DSN` | 完整 PG 连接串（**容器部署必须留空！**） | 容器内靠 `PGHOST=bigb-pg` 自动拼接；仅本地非容器调试时可填 |
| `BIGB_API_AUTH_PASSWORD` | Web 终端与 REST API 登录密码 | 自定义高强度密码（≥12 位） |
| `BIGB_API_JWT_SECRET` | JWT 会话令牌签名密钥 | `openssl rand -base64 32` |
| `BIGB_ENCRYPTION_KEY` | 微信 iLink 凭证与敏感落盘字段的 Fernet 加密密钥 | `openssl rand -base64 32` |

#### 强烈推荐密钥（赋能 AI 复盘、强提醒与异地加密备份）
| 变量名 | 用途说明 | 说明 |
| :--- | :--- | :--- |
| `BIGB_GEMINI_API_KEY` | Google Gemini API Key（支持多模态图文复盘与聊天） | Google AI Studio 获取 |
| `BIGB_BARK_DEVICE_KEY` | iOS Bark 设备推送 Key | iOS 装 Bark App 复制 Key（不含 URL 前缀） |
| `BIGB_BACKUP_PASSPHRASE` | 第 3 层加密异地备份口令（OpenSSL AES-256-CBC） | `openssl rand -base64 24`，务必单独离线妥善记录 |

#### 按需可选密钥
| 变量名 | 用途说明 |
| :--- | :--- |
| `BIGB_OPENAI_API_KEY` | OpenAI 或 OpenAI 兼容网关（如 DeepSeek / OneAPI 等）API Key |
| `BIGB_WIND_MCP_TOKEN` | Wind 只读情报 MCP 鉴权 Token（仅启用 `mcp_servers.toml` 时需要） |
| `BIGB_FEISHU_APP_ID` / `BIGB_FEISHU_APP_SECRET` / `BIGB_FEISHU_RECEIVE_ID` | 飞书自建应用推送凭据 |
| `BIGB_WEB_AUTH_SECRET` / `BIGB_COOKIE_ENC_KEY` | 扩展 Web 签名 / 同花顺 Cookie 加密独立密钥（未设时与主密钥回退兼容） |
| `BIGB_BACKUP_AGE_RECIPIENT` | 若偏好使用 `age` 公钥加密替代 OpenSSL 口令加密，填 `age1...` 公钥 |
| `BIGB_TV_WEBHOOK_TOKEN` | TradingView Webhook 告警校验令牌 |
| `BIGB_NUC_BRIDGE_TOKEN` | 局域网 Windows NUC 券商/QMT 行情桥接令牌 |
| `BIGB_CHOICE_USERNAME` / `BIGB_CHOICE_PASSWORD` | 东方财富 Choice 终端采集账号（仅开启 `[choice].enabled = true` 时需要） |

---

### 2.2 `settings.toml`（主功能配置）

模板见 [config/settings.example.toml](../config/settings.example.toml)。

| 配置节 | 关键字段 | 默认值 | 说明与调优建议 |
| :--- | :--- | :--- | :--- |
| `[paths]` | `data_dir` / `raw_dir` / `db_path` / `workspace_dir` / `artifacts_dir` / `log_dir` / `plugins_dir` / `skills_dir` | 相对 `BIGB_HOME` | **强烈建议保持相对路径**，这样同一份配置在宿主机和容器内（`/app`、`/bigb`）完全通用，不会因路径硬编码报错 |
| `[tushare]` | `request_interval_sec` | `0.22` | 每次请求最小间隔（秒）。Pro 高积分可保持 `0.15~0.22`；Free 档建议调大至 `0.5~1.0` 避免触发频控 |
| `[tushare]` | `max_retries` | `3` | 网络抖动重试次数，建议 `3~5` |
| `[bark]` | `enabled` | `false` | 飞牛生产建议设为 `true` |
| `[bark]` | `server_url` | `https://api.day.app` | 默认官方服务，也可改自建 Bark Server |
| `[bark]` | `group` / `sound` | `bigb_stock` / `alarm` | iOS 通知分组与提示音 |
| `[bark]` | `critical_level` | `critical` | 可选 `critical`（穿透静音，适合盘中盯盘与死信告警）/ `timeSensitive`（时效性）/ `active`（普通） |
| `[feishu]` | `enabled` / `receive_id_type` | `false` / `open_id` | 如需图文复盘卡片推送至飞书，开启并配置 `open_id` 或 `chat_id` |
| `[gemini]` | `enabled` / `model` | `false` / `gemini-2.5-flash` | NAS 直连 Gemini 时开启；日常高性价比选 `gemini-2.5-flash`，深度多模态复盘可在 Web 端按次切换更高阶模型 |
| `[gemini]` | `proxy_url` | `""` | **直连环境务必留空**；仅需代理访问时填写（如 `http://host.docker.internal:7890`），代理仅作用于 Gemini 客户端，不影响国内行情源 |
| `[gemini]` | `base_url` / `timeout_sec` | `""` / `60.0` | 自定义中转网关与超时；开启深度思考模型时可调至 `90.0` |
| `[openai]` | `enabled` / `model` / `base_url` | `false` / `gpt-4o-mini` / `""` | 作为双槽位备选或接入 OpenAI 兼容模型 |
| `[web]` | `host` / `port` | `0.0.0.0` / `18930` | 监听端口建议统一 `18930`（与 `docker-compose.yml` 保持一致） |
| `[web]` | `web_public_enabled` | `false` | **强烈建议保持 `false`**！开启后允许公网 IP 访问；默认仅放行回环与 RFC1918/Docker 内网段，拒绝一切公网直连 |
| `[web]` | `trusted_proxies` | `[]` | 显式受信任反代 IP/CIDR 白名单（如 `["172.18.0.0/16"]`，亦可由环境变量 `BIGB_TRUSTED_PROXIES` 覆盖）；默认空表示**绝不轻信任何 `X-Forwarded-For` 请求头**，命中白名单时按右向左解析真实客户端 IP |
| `[strategy]` | `default_backfill_start` | `2022-01-01` | 首次全量历史回补起始日 |
| `[strategy]` | `max_daily_picks` / `min_daily_picks` | `5` / `0` | 每日精选上限与下限 |
| `[strategy]` | `max_limit_up_streak` | `3` | 候选连板数硬上限（过滤高位情绪博弈） |
| `[strategy]` | `weak_market_breadth_floor` | `0.35` | 弱市熔断宽度下限（全市场站上 MA20 比例低于 35% 触发弱市风控） |
| `[strategy]` | `allow_zero_picks_on_weak_market` | `true` | **强烈建议 `true`**，弱市允许空仓输出 0 只标的 |
| `[monitor]` | `poll_interval_sec` | `3.0` | 盘中行情轮询周期（秒），推荐 `3.0~5.0`，过小易被东财限流 |
| `[monitor]` | `watch_reload_interval_sec` | `30.0` | 自选文件 `manual_watch.json` 热重载间隔（秒） |
| `[monitor]` | `alert_cooldown_sec` | `300.0` | 同标的同事件告警冷却时间（5 分钟防刷屏） |
| `[monitor]` | `auction_open_min_pct` / `auction_open_max_pct` | `-3.0` / `5.0` | 集合竞价默认开盘涨跌幅护栏（高开过多防追高、低开过深防核按钮） |
| `[monitor]` | `min_intraday_vol_ratio` / `require_above_vwap` | `1.2` / `true` | 盘中突破最小量比与分时均价上方过滤 |

---

### 2.3 `sources.toml`（多源数据路由配置）

模板见 [config/sources.example.toml](../config/sources.example.toml)。

- **`tushare_tier`**：`"pro"` 或 `"free"`（可被环境变量 `BIGB_TUSHARE_TIER` 覆盖）。
  - **架构铁律**：`[batch_routing]` 中 `daily_kline` 与 `adj_factor` **必须始终保持同源（均为 `"tushare"`）**，严禁混源导致复权因子漂移！
- **`[realtime_routing]`**：默认 `primary = "eastmoney"`、`fallback = "tdx"`（当东财超时或异常时自动无感切换通达信 `pytdx`）。
- **`[plugins.shortline_feed]`**：推荐保持 `enabled = true`，每日盘后自动采集 5 个不可回补短线数据集（`market_sentiment`, `limit_ladder`, `limit_broken`, `theme_sector`, `lhb_detail`）。

---

### 2.4 `mcp_servers.toml`（外部只读情报 MCP）

模板见 [config/mcp_servers.example.toml](../config/mcp_servers.example.toml)。

- 仅当需要通过 Wind MCP 等外部只读情报做财报/公告排雷时配置。
- `token_env` 指向 `secrets.env` 中的变量名（如 `BIGB_WIND_MCP_TOKEN`），**切勿把真实 Token 直接写进 `mcp_servers.toml`**。
- 系统保证外部情报仅在用户显式触发时调用，绝不混入 `data/raw/` 历史行情湖。

---

### 2.5 `stock_archetypes.toml`（4 类股性原型护栏）

默认内置在 [config/stock_archetypes.toml](../config/stock_archetypes.toml)，如需微调可复制到 `$BIGB_HOME/config/stock_archetypes.toml` 覆写：

| 原型标识 | 中文名称 | 默认最大止损上限 | ATR 止损倍数 | 竞价开盘带 |
| :--- | :--- | :---: | :---: | :---: |
| `large_cap_trend` | 大盘趋势权重（≥300 亿） | `8.0%` | `1.6x` | `-2.0% ~ +3.5%` |
| `mid_small_elastic` | 中小盘弹性（20~150 亿） | `10.0%` | `2.0x` | `-3.0% ~ +5.0%` |
| `range_oscillator` | 宽幅箱体震荡 | `9.0%` | `1.8x` | `-2.5% ~ +4.0%` |
| `high_beta_theme` | 高波动强势题材 | `12.0%` | `2.2x` | `-3.5% ~ +6.0%` |

---

### 2.6 `deploy/.env`（Docker Compose 宿主机参数）

仅存在于部署机 `deploy/.env`（**严禁提交 Git**）：

```dotenv
# 飞牛 1TB 本地专用卷路径（严禁填 SMB/NFS 路径）
BIGB_HOME=/vol2/bigb_stock

# 局域网访问 Web 终端 (:18930) 绑定的 NAS 内网 IP（勿填 0.0.0.0 暴露公网）
BIGB_API_BIND_IP=192.168.x.x

# PostgreSQL 绑定 IP：默认 127.0.0.1 仅本机可连；若局域网电脑用 DataGrip 连接，改为 NAS 内网 IP
BIGB_PG_BIND_IP=127.0.0.1
```

---

## 3. 四套场景化推荐配置方案

### 方案 A：飞牛 fnOS 8GB NAS 生产主力推荐（直连 Gemini + Bark + Tushare Pro）

> 适合硬件：i3-8100（4C4T）/ 8GB RAM / 1TB 本地专用卷，NAS 网络可直连 Gemini，已开 Bark。

**`$BIGB_HOME/config/settings.toml`：**
```toml
[paths]
data_dir = "data"
raw_dir = "data/raw"
db_path = "db/catalog.duckdb"
workspace_dir = "workspace"
artifacts_dir = "artifacts"
log_dir = "logs"
plugins_dir = "plugins"
skills_dir = "skills"

[tushare]
request_interval_sec = 0.22
max_retries = 3

[feishu]
enabled = false
receive_id_type = "open_id"

[bark]
enabled = true
server_url = "https://api.day.app"
group = "bigb_stock"
sound = "alarm"
critical_level = "critical"

[gemini]
enabled = true
model = "gemini-2.5-flash"
proxy_url = ""
base_url = ""
timeout_sec = 60.0

[openai]
enabled = false
model = "gpt-4o-mini"
base_url = ""
timeout_sec = 60.0

[web]
host = "0.0.0.0"
port = 18930
web_public_enabled = false

[nuc_bridge]
enabled = false

[tradingview]
watchlist_enabled = true
webhook_enabled = false
webhook_port = 18910

[strategy]
default_backfill_start = "2022-01-01"
max_daily_picks = 5
min_daily_picks = 0
max_limit_up_streak = 3
weak_market_breadth_floor = 0.35
weak_market_index_ma_days = 20
allow_zero_picks_on_weak_market = true

[monitor]
poll_interval_sec = 3.0
watch_reload_interval_sec = 30.0
alert_cooldown_sec = 300.0
auction_open_min_pct = -3.0
auction_open_max_pct = 5.0
min_intraday_vol_ratio = 1.2
require_above_vwap = true
```

**`$BIGB_HOME/config/sources.toml`：**
```toml
tushare_tier = "pro"

[batch_routing]
trade_cal = "tushare"
stock_basic = "tushare"
daily_kline = "tushare"
adj_factor = "tushare"
daily_basic = "tushare"
sw_index = "tushare"
index_daily = "tushare"
stk_limit = "tushare"
moneyflow = "tushare"
moneyflow_em = "eastmoney"
hist_st_flags = "baostock"
intraday_bar = "tdx"
l2_archive = "l2_local"
l2_archive_dir = "data/l2_archives"

[realtime_routing]
primary = "eastmoney"
fallback = "tdx"
poll_interval_sec = 3.0

[plugins.shortline_feed]
enabled = true
datasets = ["market_sentiment", "limit_ladder", "limit_broken", "theme_sector", "lhb_detail"]
timeout_sec = 15
max_retries = 3

[choice]
enabled = false
auto_logout = true
```

---

### 方案 B：零成本 Free 档长期运行配置（Tushare 低积分 / 免费账号）

> 特点：无需续费 Tushare Pro 积分，自动切换本地精确涨跌停公式、通达信/BaoStock 免费指数与东财隔离资金流，并依赖 `crontab.batch` 每小时 `:10` 的 `drip-sync` 自动滴灌补齐 `adj_factor` 缺口。

只需在方案 A 基础上调整两处：
1. **`sources.toml`**：
   ```toml
   tushare_tier = "free"
   ```
2. **`settings.toml`**：
   ```toml
   [tushare]
   request_interval_sec = 0.65   # 降低请求频率避免免费档触发限流
   max_retries = 4
   ```

> **提示**：免费档遇到多日未开机断更时，18:10 的盘后选股会被 `adj_factor` 对齐闸门安全拦截（防止缺口日误算复权），随后每小时滴灌自动补齐（每次补 1 天），追平后自动恢复正常选股。

---

### 方案 C：macOS / Linux 本地开发与策略回测配置

> 特点：关闭外发强提醒避免测试误骚扰手机，端口避让冲突，可按需开启代理访问 Gemini。

```toml
[bark]
enabled = false               # 本地开发测试建议关闭，默认降级到终端 Console 输出

[gemini]
enabled = true
model = "gemini-2.5-flash"
proxy_url = "http://127.0.0.1:7890"   # 如 Mac 本机走代理可填；透明代理则留空
timeout_sec = 60.0

[web]
host = "127.0.0.1"            # 仅监听本机回环
port = 18930
web_public_enabled = false
```

---

### 方案 D：高配 NAS 扩容调优参考（16GB+ RAM / 6C+ CPU）

若后续给飞牛加装内存至 16GB 或迁移至更高配主机，可在 [deploy/docker-compose.yml](../deploy/docker-compose.yml) 中放宽以下参数：

| 容器 | 8GB 默认配置 | 16GB+ 推荐调优 |
| :--- | :--- | :--- |
| `bigb-pg` | `mem_limit: 512m` / `shared_buffers=128MB` | `mem_limit: 1g` / `shared_buffers=256MB` / `work_mem=16MB` |
| `bigb-api` | `mem_limit: 1g` / `BIGB_DUCKDB_MEMORY_LIMIT=512MB` | `mem_limit: 2g` / `BIGB_DUCKDB_MEMORY_LIMIT=1GB` |
| `bigb-batch` | `mem_limit: 3g` / `BIGB_DUCKDB_MEMORY_LIMIT=1.5GB` / `POLARS_MAX_THREADS=3` | `mem_limit: 6g` / `BIGB_DUCKDB_MEMORY_LIMIT=3GB` / `POLARS_MAX_THREADS=4` |
| `bigb-monitor` | `mem_limit: 192m` | **保持 `192m` 无需调大**（轻量化边界） |

---

## 4. 关键专项配置最佳实践

### 4.1 推送通道分工建议
- **Bark（强烈必开）**：盘中盯盘触发（买区/突破/止损）、盯盘心跳失联（>5 分钟）、18:40 盘后超时、`8m` DSL 收线预警、同花顺 Cookie 过期告警。建议 `critical_level = "critical"` 确保重要风控告警能穿透 iOS 静音模式。
- **微信 ClawBot（iLink）**：交互式双向 AI 投研助手——发股票代码拉取高清 K 线图与复盘报告、随时发指令提案改止损/加自选并短码确认。
- **飞书（可选）**：适合需要在电脑端保留盘后大盘/个股复盘图文归档的场景。

### 4.2 模型双槽位与成本控制
- 系统内置每日 Token 预算警戒线（默认 `500,000 tokens/天`），超限时在响应中附带 `budget_warning` 提醒。
- **日常问答 / 微信互动（`chat_llm` 槽）**：推荐 `gemini-2.5-flash`（响应快、工具调用稳、费用极低）。
- **深度多模态看图复盘（`vision_llm` 槽）**：在 Web 端调用 `GET /api/v1/llm/models` 动态发现可用模型后，可按需临时切换至更高思考强度的多模态模型进行关键标的深度推演。

### 4.3 网络分流建议
- **国内外分流**：A 股行情源（Tushare、东方财富、通达信 `pytdx`、BaoStock）与微信 iLink、Bark（或国内直连节点）应走 **国内直连**，避免走海外代理导致高延迟或被行情站拦截。
- **Gemini 隔离**：若宿主机本身可直连 Gemini，将 `[gemini].proxy_url` 留空即可；若宿主机默认国内直连且只有局部代理端口，仅填写 `[gemini].proxy_url` 即可实现单通道代理，不污染其他模块。

### 4.4 安全自检清单（上线前必核对）
- [ ] `ls -l $BIGB_HOME/config/secrets.env` 权限为 `-rw-------`（`0600`）。
- [ ] `settings.toml`、`sources.toml`、`mcp_servers.toml` 中 **零真实密钥**。
- [ ] 容器部署环境下 `secrets.env` 内 `BIGB_PG_DSN=` **已留空**。
- [ ] `settings.toml` 内 `[web].web_public_enabled = false`，且 `deploy/.env` 中 `BIGB_API_BIND_IP` 填的是 **局域网私有 IP** 而非 `0.0.0.0`。
- [ ] 如开启局域网 DataGrip 连接，已在 DataGrip 连接属性勾选 **Tx: Manual（手动提交）**。
