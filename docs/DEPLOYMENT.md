# bigb_stock 详细部署与运维文档

本文档涵盖 `bigb_stock` 在 **飞牛 NAS（fnOS）4 容器生产环境** 与 **macOS / Linux 本地开发环境** 的完整部署流程、首次数据同步与维表初始化、上线 5 项联调验收、定时调度、三层备份恢复演练及常见故障排查。

> 配合阅读：[配置详解与推荐方案](CONFIGURATION.md) ｜ [飞牛 NAS 快速命令卡片](../deploy/README_NAS.md)

---

## 1. 环境与硬件要求

### 1.1 生产目标环境（飞牛 fnOS NAS 推荐基线）
- **CPU**：`x86_64` / `amd64` 4 核及以上（已在 Intel Core i3-8100 4C4T 实测）
- **内存**：最低 **8GB RAM**（推荐预留 ~5GB 给 4 容器；若未来并发多策略可扩展至 16GB）
- **磁盘**：强烈建议划分独立 **本地专用卷（如 1TB 卷 `/vol2`）** 挂载为 `BIGB_HOME`
  - **存储铁律**：`pgdata/`（PostgreSQL）与 `db/catalog.duckdb`（DuckDB）**必须位于 NAS 本地磁盘卷**，严禁跨 SMB / NFS 网络挂载写入（否则极易导致锁损坏或数据库文件损坏）。
  - **文件系统推荐**：优先 `btrfs`（支持定时只读快照，天然构成第 2 层备份）；若为 `ext4` 则配合异盘 `rsync` 增量同步。
- **容器运行时**：Docker Engine 24+ & Docker Compose v2（`docker compose version`）
- **网络环境**：
  - A 股行情源（Tushare / 东财 / 通达信 `pytdx` / BaoStock）与微信 iLink 建议国内直连；
  - Gemini 通道：若 NAS 可直连 Gemini，留空 `proxy_url` 即可；如需代理，可在 `settings.toml` 单独设置 `[gemini].proxy_url` 实现单通道隔离代理。

### 1.2 4 容器资源预算与物理隔离设计

编排文件见 [deploy/docker-compose.yml](../deploy/docker-compose.yml)：

| 容器名 | 基础镜像 / 构建文件 | 内存上限 | CPU | 卷挂载权限 | 核心职责 |
| :--- | :--- | :---: | :---: | :--- | :--- |
| `bigb-pg` | `postgres:16-alpine` | `512m` | `1.0` | `pgdata` 读写 | PostgreSQL 16 业务单库（`shared_buffers=128MB`、`work_mem=8MB`、`max_connections=30`） |
| `bigb-monitor` | [Dockerfile.monitor](../deploy/Dockerfile.monitor) | `192m` | `0.5` | `config:ro`、`workspace`/`logs` 读写 | 常驻极轻盘中盯盘（仅含核心依赖 + `pytdx`，零 DuckDB/Polars/ML，常驻 RSS ~65MB） |
| `bigb-api` | [Dockerfile.api](../deploy/Dockerfile.api) | `1g` | `2.0` | `config`/`data`/`db`/`plugins`/`skills`/`artifacts` 严格 **`:ro` 只读**；`workspace`/`logs` 读写 | FastAPI 网关 + 暗色 Web 看盘终端（`:18930`）+ AI 复盘 + 微信 Bot；启动自动执行 PG 迁移 |
| `bigb-batch` | [Dockerfile.batch](../deploy/Dockerfile.batch) | `3g` | `3.0` | `config`/`plugins`/`skills` 只读；`data`/`db`/`workspace`/`artifacts`/`logs` 读写 | `supercronic` 盘后流水线、每小时滴灌、心跳与 18:40 巡检、每日 `pg_dump`；Polars/DuckDB 峰值控在 `<1.2GB` |

---

## 2. 飞牛 fnOS NAS 完整生产部署（Step-by-Step）

### Step 1：在 NAS 本地专用卷初始化 `BIGB_HOME`

SSH 登录飞牛 NAS，假设 1TB 本地专用卷挂载在 `/vol2`（请按实际卷路径调整）：

```bash
# 确认卷挂载点、可用空间及文件系统类型（推荐 btrfs）
df -Th /vol2

# 初始化运行数据根目录（BIGB_HOME）
export BIGB_HOME=/vol2/bigb_stock
mkdir -p "${BIGB_HOME}"/{config,data/raw,db,pgdata,plugins,skills,workspace/trade_plans,workspace/backups/pg,workspace/backups/offsite,workspace/stock_profiles,workspace/intel_cache,workspace/case_charts,artifacts,logs}
```

### Step 2：获取代码仓与同步历史行情湖

#### 2.1 在 NAS 克隆或同步代码仓
```bash
# 方式 A：直接从你的 Gitea / Git 私有仓库克隆（推荐，后续 git pull 一键升级）
git clone <你的Git仓库地址> /vol2/bigb_stock_code

# 方式 B：从 Mac 本地 rsync 推送代码仓（务必排除 .venv 和缓存）
rsync -avz --delete \
  --exclude='.venv/' \
  --exclude='.git/' \
  --exclude='__pycache__/' \
  --exclude='.pytest_cache/' \
  --exclude='.ruff_cache/' \
  --exclude='deploy/.env' \
  ~/bigb_stock_code/ <NAS_USER>@<NAS_LAN_IP>:/vol2/bigb_stock_code/
```

#### 2.2 同步已有历史行情湖（如从 Mac 迁移 1,192 天 Parquet 湖）
> **重大避坑提示**：同步运行目录时 **必须排除 `pgdata/`**！切勿将 Mac 本机或异构架构下的 PostgreSQL 数据目录直接拷贝进飞牛容器，应让飞牛上的 `postgres:16-alpine` 原地初始化干净库后通过 `bigb db sync-dim` 重建维表（如有旧业务数据则用 `pg_dump` / `pg_restore` 逻辑迁移）。

```bash
# 从 Mac 同步 Parquet 行情湖、DuckDB 目录、配置、插件与技能（严格排除 pgdata/ 和 logs/）
rsync -avh --progress \
  --exclude='pgdata/' \
  --exclude='logs/' \
  --exclude='config/secrets.env' \
  ~/bigb_stock/ <NAS_USER>@<NAS_LAN_IP>:/vol2/bigb_stock/
```

> 若从零开始部署（无历史行情湖），跳过同步并在容器启动后于 `bigb-batch` 执行 `bigb ingest sync --start-date 2022-01-01` 完成首次回补。

### Step 3：配置单点密钥 `secrets.env` 与非敏感 `*.toml`

```bash
cd /vol2/bigb_stock_code

# 如首次部署尚未有配置文件，从模板复制
cp -n config/secrets.env.example "${BIGB_HOME}/config/secrets.env"
chmod 600 "${BIGB_HOME}/config/secrets.env"
cp -n config/settings.example.toml "${BIGB_HOME}/config/settings.toml"
cp -n config/sources.example.toml "${BIGB_HOME}/config/sources.toml"
cp -n config/mcp_servers.example.toml "${BIGB_HOME}/config/mcp_servers.toml"
```

先在 NAS 上用 `openssl` 生成 3 组高强度随机密钥（勿复用弱密码）：

```bash
echo "PG_PASS:     $(openssl rand -hex 20)"
echo "JWT_SECRET:  $(openssl rand -base64 32)"
echo "ENC_KEY:     $(openssl rand -base64 32)"
echo "BACKUP_PASS: $(openssl rand -base64 24)"
```

编辑 `${BIGB_HOME}/config/secrets.env`（具体字段含义详见 [配置详解](CONFIGURATION.md)）：
- 必填：`BIGB_TUSHARE_TOKEN`、`BIGB_PG_PASSWORD`、`BIGB_API_AUTH_PASSWORD`、`BIGB_API_JWT_SECRET`、`BIGB_ENCRYPTION_KEY`
- 推荐：`BIGB_GEMINI_API_KEY`、`BIGB_BARK_DEVICE_KEY`、`BIGB_BACKUP_PASSPHRASE`
- **关键避坑**：**容器部署时 `BIGB_PG_DSN=` 务必保持留空**！容器内会通过环境变量 `PGHOST=bigb-pg`、`PGPORT=5432` 自动拼接连接串；若残留本机 `127.0.0.1` 的 DSN，会导致容器无法连接 PostgreSQL。

同时核对 `${BIGB_HOME}/config/settings.toml`：
- `[web].port = 18930`、`[web].web_public_enabled = false`
- `[gemini].enabled = true`、`[gemini].proxy_url = ""`（直连留空）
- `[bark].enabled = true`、`[bark].critical_level = "critical"`

### Step 4：创建 `deploy/.env` 并启动 4 容器栈

在 NAS 上创建 `/vol2/bigb_stock_code/deploy/.env`（该文件已被 `.gitignore` 忽略，绝不提交）：

```bash
cat > /vol2/bigb_stock_code/deploy/.env <<'EOF'
BIGB_HOME=/vol2/bigb_stock
# 必填：替换为你的飞牛 NAS 局域网 IP（切勿填 0.0.0.0 暴露公网）
BIGB_API_BIND_IP=<你的飞牛局域网IP>
# 默认仅本机访问 PG；如局域网电脑需用 DataGrip 连接，改为飞牛局域网 IP
BIGB_PG_BIND_IP=127.0.0.1
EOF
chmod 600 /vol2/bigb_stock_code/deploy/.env
```

构建并后台拉起 4 个容器（首次构建会拉取 `python:3.12-slim`、`postgres:16-alpine`、`fonts-noto-cjk`、`supercronic` 及 `uv` 锁定依赖，约耗时 3~8 分钟）：

```bash
cd /vol2/bigb_stock_code/deploy
docker compose up -d --build
```

检查全部容器状态与内存水位：

```bash
docker compose ps
docker stats --no-stream bigb-pg bigb-monitor bigb-api bigb-batch
```

预期状态：
- `bigb-pg` 与 `bigb-api` 均显示 `Up (healthy)`；
- `bigb-monitor` 常驻内存约 `50~80 MiB`（远低于 `192m` 上限）；
- 4 容器空载总内存占用约 `400~700 MiB`。

### Step 5：首次初始化维表与节假日快照

`bigb-api` 启动时已自动执行 PostgreSQL 版本化建表迁移（`0001_init.sql`、`0002_llm_audit_and_defaults.sql`），接下来从 Parquet 湖导入股票基础维表（约 5,582 只股票）并导出节假日 JSON 供极轻盯盘容器使用：

```bash
# 1. 同步股票维表到 PostgreSQL stocks_dim
docker exec bigb-api bigb db sync-dim

# 2. 导出交易日历/休市日供 bigb-monitor 零 DuckDB 判断交易日
docker exec bigb-batch bigb monitor export-holidays

# 3. 检查系统基础健康接口
curl -fsS http://<你的飞牛局域网IP>:18930/api/v1/health
```

---

## 3. 上线 5 项实机联调验收

容器跑起后，按以下顺序逐项验收：

### 验收 1：暗色 Web 终端（`:18930`）
1. 在局域网电脑/手机浏览器打开 `http://<你的飞牛局域网IP>:18930`。
2. 使用 `secrets.env` 中配置的 `BIGB_API_AUTH_PASSWORD` 登录。
3. 验证以下核心交互：
   - 搜索股票并加载暗色 TradingView K 线图，切换 `1D / 3D / 1W / 1M / 8m` 周期；
   - 默认双布林带（`default_dual_boll`）与副图 `ATR_PCT` 正常渲染；
   - 自选股新增/编辑买区与止损价/删除，并在“系统管理”页确认审计日志留痕；
   - 在“DSL 指标实验室”试跑 `M20 := MA(C, 20); PLOT(M20, "MA20");`。

### 验收 2：容器内直连 Gemini 与 AI 复盘
```bash
# 1. 网络连通性测试（返回 404/200 均说明 TLS 握手与直连正常，超时/000 则说明网络受阻）
docker exec bigb-api curl -sS -o /dev/null -w "%{http_code}\n" https://generativelanguage.googleapis.com
```
2. 在 Web 终端右侧 AI 复盘面板点击刷新模型列表，确认能拉取到 Gemini 模型列表；
3. 对任意个股执行一次 AI 复盘或 DSL 自然语言翻译，确认返回包含“客观数据事实”与“AI 评论解读”两段内容。

### 验收 3：Bark 手机端强提醒测试
```bash
docker exec bigb-api python -c '
from bigb_stock.core import load_app_config, BarkChannel, AlertMessage
cfg = load_app_config()
ok = BarkChannel(cfg.bark).send(AlertMessage(level="trigger", title="bigb_stock 上线测试", body="飞牛 NAS Bark 强提醒通道已打通"))
print("Bark sent:", ok)
'
```
确认 iOS 手机正常收到强提醒并响铃。

### 验收 4：微信 ClawBot iLink 扫码联调（M3 关卡）
```bash
docker exec -it bigb-api bigb bot ilink-poc
```
1. 终端展示扫码二维码（或登录链接），使用微信扫码授权绑定（凭证将自动经 `BIGB_ENCRYPTION_KEY` Fernet 加密保存）；
2. 测试微信文字收发、回复股票代码接收高清暗色 K 线 PNG 图片；
3. 发送一条写操作意图（如“把平安银行加入自选，止损 10.5”），确认返回 **2 位短码提案卡**，回复 `确认 <短码>` 后在 Web 自选列表核验落库成功。

### 验收 5：PostgreSQL 热备与 `pg_dump` 版本兼容实测
```bash
# 先核对容器内 pg_dump 版本与 bigb-pg (PostgreSQL 16) 兼容性
docker exec bigb-batch pg_dump --version

# 执行一次干跑与真实热备演练
docker exec bigb-batch /app/scripts/backup_pg.sh --dry-run
docker exec bigb-batch /app/scripts/backup_pg.sh
ls -lh /vol2/bigb_stock/workspace/backups/pg/
```
> **避坑提醒**：如果 `pg_dump --version` 低于服务端 PostgreSQL 16（例如 Debian 旧基础镜像自带 PG 15 客户端），会触发 `server version mismatch` 报错，此时需在 [Dockerfile.batch](../deploy/Dockerfile.batch) 中显式安装 PGDG `postgresql-client-16` 后重建 `bigb-batch`。

---

## 4. macOS / Linux 本地开发与离线测试部署

适用于策略研发、代码修改、单测回归与离线审阅工作台：

```bash
# 1. 克隆仓库并安装 Python 3.12 完整依赖（含 dev/batch/api/ml/monitor/mcp）
git clone <你的Git仓库地址> ~/bigb_stock_code
cd ~/bigb_stock_code
uv sync --python 3.12 --all-extras --frozen

# 2. 初始化本地运行目录 BIGB_HOME
export BIGB_HOME=~/bigb_stock
mkdir -p "${BIGB_HOME}"/{config,data/raw,db,pgdata,plugins,skills,workspace,artifacts,logs}
cp config/secrets.env.example "${BIGB_HOME}/config/secrets.env" && chmod 600 "${BIGB_HOME}/config/secrets.env"
cp config/settings.example.toml "${BIGB_HOME}/config/settings.toml"
cp config/sources.example.toml "${BIGB_HOME}/config/sources.toml"
cp config/mcp_servers.example.toml "${BIGB_HOME}/config/mcp_servers.toml"

# 3. 安装提交前密钥拦截钩子（gitleaks）
.venv/bin/pre-commit install

# 4. 运行全量自动化验收门禁
.venv/bin/pytest -q
.venv/bin/ruff check src tests
for f in web/js/*.js; do node --check "$f" || exit 1; done
```

---

## 5. 自动化定时任务调度（`supercronic`）

`bigb-batch` 容器内置 `supercronic` 读取 [deploy/crontab.batch](../deploy/crontab.batch)（`TZ=Asia/Shanghai`），无需在宿主机手动写业务 cron：

| 调度时间 | 执行命令 | 职责与产出日志 |
| :--- | :--- | :--- |
| 周一至周五 `18:10` | `flock -n /bigb/logs/.duckdb.lock bigb batch evening` | 主日更 → `adj_factor` 对齐闸门（含 99% 键级覆盖率与同源校验）→ 数据质量日报 → 短线 5 表日频 → 选股/打分/复盘 → 导出 `holidays.json`（`logs/batch_evening.log`） |
| 每日 `00:40-17:40, 20:40-23:40` 每小时 `:40` | `flock -n /bigb/logs/.duckdb.lock bigb ingest drip-sync` | 免费档 `adj_factor` 缺口滴灌补数（避开 18:00–19:59 晚间与备份窗口，并由 `flock` 与晚间任务互斥防抢 DuckDB 写锁，无缺口 0 秒空转返回，`logs/drip_sync.log`） |
| 周一至周五 `09:20-15:05` 每 5 分钟 | `bigb monitor check-health --heartbeat` | 盘中盯盘死信守护：若连续 >5 分钟无心跳立即发 Bark 强告警（`logs/health_heartbeat.log`） |
| 周一至周五 `18:40` | `bigb monitor check-health --deadline` | 盘后批次完成截止检查：若 18:40 仍未成功完成则立即告警（`logs/health_deadline.log`） |
| 每日 `18:50` | `/app/scripts/backup_pg.sh` | PostgreSQL `pg_dump -Fc` 热备至 `workspace/backups/pg/YYYYMMDD.dump`，自动滚动保留 30 天（`logs/backup_pg.log`） |

查看定时任务实时日志：
```bash
docker logs -f --tail 100 bigb-batch
tail -f /vol2/bigb_stock/logs/batch_evening.log
```

---

## 6. 三层备份体系与灾难恢复演练

> **运维原则**：同盘不算备份；切勿冷拷贝运行中的 `pgdata/`。

### 第一层：每日 PostgreSQL 热备（已自动纳入 `bigb-batch`）
- 每日 `18:50` 生成自定义压缩归档 `workspace/backups/pg/YYYYMMDD.dump`（权限 `0600`），落盘前自动以 `pg_restore --list` 校验完整性，保留最近 30 天。
- **单库恢复命令**：
  ```bash
  docker exec -i bigb-pg pg_restore -U bigb -d bigb_stock --clean --if-exists \
    < /vol2/bigb_stock/workspace/backups/pg/20261206.dump
  ```

### 第二层：1TB 专用卷本机快照 / 异盘镜像（保留 14 天）
- **`btrfs` 文件系统（推荐）**：在飞牛 fnOS 存储管理中为 `/vol2/bigb_stock` 开启每日 `03:00` 自动快照，保留 14 天。
- **`ext4` 文件系统**：在飞牛宿主机计划任务中每日 `03:00` 增量同步到 18TB 主池的另一块物理盘（**排除 `pgdata/`**）：
  ```bash
  rsync -a --delete --exclude='pgdata/' /vol2/bigb_stock/ /vol1/backups/bigb_stock_mirror/
  ```

### 第三层：每周加密异地备份（`scripts/backup_offsite.sh`）
打包最新 `pg_dump`、`config/secrets.env`、`config/*.toml`、`skills/` 与案例图片，本地使用 `age`（优先）或 OpenSSL AES-256-CBC（PBKDF2 20 万次迭代）加密并生成 `.sha256`，再通过 `rsync` 或 `rclone` 推送到异盘/网盘/异地主机。

在飞牛宿主机计划任务中配置每周日 `04:00` 执行：
```bash
export BIGB_HOME=/vol2/bigb_stock
# 二选一或同时配置：
export OFFSITE_RSYNC_TARGET="user@offsite-host:/backups/bigb_stock/"
# export OFFSITE_RCLONE_REMOTE="mycloud:bigb_stock_backups/"

/vol2/bigb_stock_code/scripts/backup_offsite.sh --verify
```

**解密校验演练命令（建议上线后至少演练一次）**：
```bash
# OpenSSL 方式验证压缩包目录列表
openssl enc -d -aes-256-cbc -pbkdf2 -iter 200000 \
  -in /vol2/bigb_stock/workspace/backups/offsite/bigb_offsite_20261206.tar.gz.enc \
  | tar -tzf -
```

---

## 7. 日常升级、回滚与高频故障排查

### 7.1 代码更新与无损升级
```bash
cd /vol2/bigb_stock_code
git pull --ff-only
cd deploy
docker compose up -d --build
docker compose ps
```
> PostgreSQL 业务库迁移为幂等增量脚本，`bigb-api` 重启时会自动检查并仅执行未应用的新编号迁移。

### 7.2 常见问题排错速查

| 现象 / 报错 | 常见原因 | 解决方案 |
| :--- | :--- | :--- |
| `bigb-api` 启动报连接 PG 失败（`127.0.0.1:5432 connection refused`） | `secrets.env` 里残留了非空的 `BIGB_PG_DSN` | 清空 `BIGB_PG_DSN=` 后 `docker compose restart bigb-api bigb-batch` |
| 局域网打不开 `http://<NAS_IP>:18930` | `deploy/.env` 未设置 `BIGB_API_BIND_IP`（默认绑 `127.0.0.1`）或 NAS 防火墙未放行 `18930` | 检查 `deploy/.env` 与 `docker compose ps` 端口映射，并放行内网 `18930/tcp` |
| 访问 API 返回 `403 Public network access is disabled` | 来访经过公网穿透/反向代理，且 `web_public_enabled=false` | 推荐改用 WireGuard / Tailscale 等内网组网访问；严禁无保护直接暴露公网 |
| 盘后选股提示被 `adj_factor` 对齐闸门拦停 | `free` 档或网络中断导致当日复权因子未与日线齐平 | 等待每小时 `:10` `drip-sync` 自动补齐，或手动 `docker exec bigb-batch bigb ingest drip-sync` |
| `bigb-monitor` 频繁报东财行情失败 | 轮询间隔过短被限流 | 将 `settings.toml` 中 `[monitor].poll_interval_sec` 调大至 `4.0~5.0`，系统会自动降级 `pytdx` |
| `backup_pg.sh` 报 `server version mismatch` | `bigb-batch` 内 `pg_dump` 主版本低于 `bigb-pg` (16) | 核查 `docker exec bigb-batch pg_dump --version`，升级 `Dockerfile.batch` 客户端版本至 16+ |
| DataGrip 修改 `watch_items` 报 `CHECK constraint` 错误 | 触发了内置风控约束（如 `buy_zone_low > buy_zone_high` 或止损 ≤ 0） | 修正非法价格；并务必确认 DataGrip 已开启 **Tx: Manual（手动提交）** |
