# bigb_stock — fnOS NAS 部署与运维指南（4 容器完整栈）

## 1. 目标硬件与资源预算

- **主机**：自组飞牛 NAS（fnOS），Intel Core i3-8100（4C4T `x86_64` / `amd64`）、8GB 内存（建议后续按需加装 1×8GB DDR4 升至 16GB）、18TB 存储池，单独划出 **1TB 本地专用卷** 挂载为 `BIGB_HOME`。
- **架构要求**：所有镜像均按 `linux/amd64` 构建，固定 Python `3.12` + `uv.lock`。

| 容器 | 镜像 | `mem_limit` | `cpus` | 关键限制与调优 |
| :--- | :--- | :---: | :---: | :--- |
| `bigb-pg` | `postgres:16-alpine` | `512m` | `1.0` | `shared_buffers=128MB`、`work_mem=8MB`、`max_connections=30`；默认绑定 `127.0.0.1` |
| `bigb-monitor` | `bigb-stock-monitor:m1` | `192m` | `0.5` | 仅安装核心依赖 + `pytdx`，不含 DuckDB / Polars / PyArrow / LightGBM；常驻 RSS ~65MB |
| `bigb-api` | `bigb-stock-api:m2` | `1g` | `2.0` | FastAPI + 暗色 Web 终端（`:18930`）；`data/`、`db/`、`config/`、`artifacts/` 严格 `:ro` 只读挂载；启动自动执行 PG 迁移 |
| `bigb-batch` | `bigb-stock-batch:m1` | `3g` | `3.0` | `POLARS_MAX_THREADS=3`、`BIGB_DUCKDB_MEMORY_LIMIT=1.5GB`、`BIGB_DUCKDB_THREADS=2`；策略串行运行，单次峰值 < 1.2GB |

> **存储红线**：`BIGB_HOME`（尤其是 `pgdata/` 与 `db/catalog.duckdb`）**必须位于 NAS 本地磁盘卷**，严禁跨 SMB/NFS 挂载写 PostgreSQL 或 DuckDB。如 NAS 具备 SSD 缓存盘/独立 SSD 卷，优先将 `pgdata/` 与 `db/` 放置于 SSD。

---

## 2. 首次部署步骤（fnOS）

### 2.1 准备 `BIGB_HOME` 目录（1TB 专用卷）

假设 fnOS 1TB 专用卷挂载在 `/vol2/bigb_stock`：

```bash
export BIGB_HOME=/vol2/bigb_stock
mkdir -p "${BIGB_HOME}"/{config,data/raw,db,pgdata,plugins,skills,workspace/trade_plans,workspace/backups/pg,workspace/backups/offsite,workspace/stock_profiles,workspace/intel_cache,artifacts,logs}
```

### 2.2 准备单点密钥与非敏感配置

```bash
cp config/secrets.env.example "${BIGB_HOME}/config/secrets.env"
chmod 600 "${BIGB_HOME}/config/secrets.env"
cp config/settings.example.toml "${BIGB_HOME}/config/settings.toml"
cp config/sources.example.toml "${BIGB_HOME}/config/sources.toml"
cp config/mcp_servers.example.toml "${BIGB_HOME}/config/mcp_servers.toml"
```

编辑 `${BIGB_HOME}/config/secrets.env`，至少填入：
- `BIGB_PG_PASSWORD`（PostgreSQL 强密码，必填；**注意容器部署时 `BIGB_PG_DSN` 请保持留空**，由容器内 `PGHOST=bigb-pg` 自动拼接）
- `BIGB_API_AUTH_PASSWORD`（Web 终端登录密码）
- `BIGB_API_JWT_SECRET`、`BIGB_ENCRYPTION_KEY`（建议各用 `openssl rand -base64 32` 生成）
- `BIGB_TUSHARE_TOKEN`（Tushare Token）
- `BIGB_GEMINI_API_KEY`（Gemini API Key；NAS 可直连 Gemini 时 `settings.toml` 中 `proxy_url` 留空即可）
- `BIGB_BARK_DEVICE_KEY`（强烈建议配置，并在 `settings.toml` 开启 `[bark] enabled = true`，用于盘中盯盘强提醒、心跳失联告警、DSL 预警与 18:40 日更超时告警）
- `BIGB_BACKUP_PASSPHRASE`（用于第 3 层加密异地备份）

> 严禁将任何密钥写入 `settings.toml`、`sources.toml` 或代码仓库。

### 2.3 启动 4 容器栈与首次初始化

在 `deploy/` 目录创建本地 `.env`（不提交 Git）指定 NAS 路径与局域网绑定 IP：

```bash
cat > deploy/.env <<'EOF'
BIGB_HOME=/vol2/bigb_stock
# 必填：填 NAS 局域网 IP 以便局域网浏览器访问 http://<NAS_IP>:18930（默认 127.0.0.1 仅本机可访问）
BIGB_API_BIND_IP=<你的飞牛局域网IP>
# 如需局域网电脑 DataGrip 访问，填 NAS 局域网 IP（切勿填 0.0.0.0 暴露公网）；否则保持 127.0.0.1
BIGB_PG_BIND_IP=127.0.0.1
EOF

cd deploy
docker compose up -d --build
docker compose ps
docker stats --no-stream bigb-pg bigb-monitor bigb-api bigb-batch

# 首次启动后导入 5,582 只股票维表到 PostgreSQL（建表迁移由 bigb-api 启动自动执行）
docker exec bigb-api bigb db sync-dim
```

### 2.4 上线快速验收（Gemini / Bark / 微信 ClawBot）

```bash
# 1. 验证容器内直连 Gemini
docker exec bigb-api curl -sS -o /dev/null -w "%{http_code}\n" https://generativelanguage.googleapis.com

# 2. 验证 Bark 手机强提醒推送
docker exec bigb-api python -c '
from bigb_stock.core import load_app_config, BarkChannel, AlertMessage
cfg = load_app_config()
print("sent:", BarkChannel(cfg.bark).send(AlertMessage(level="trigger", title="bigb_stock 测试", body="飞牛 NAS Bark 通道正常")))
'

# 3. 微信 ClawBot iLink 扫码联调（M3 关卡）
docker exec -it bigb-api bigb bot ilink-poc
```

### 2.5 DataGrip 安全连接习惯

1. 仅限内网连接 `${BIGB_PG_BIND_IP}:5432`。
2. DataGrip 连接配置务必开启 **Tx: Manual（手动提交）**，所有人工数据修改均需显式 `Commit`，避免误删误改。
3. 禁止在 DataGrip 中手改表结构（DDL 仅由版本化迁移脚本管理）。

---

## 3. 定时调度与双线数据源运行模式

`bigb-batch` 内置 `supercronic` 读取 `deploy/crontab.batch`（`TZ=Asia/Shanghai`）：

| 时间 | 任务 | 说明 |
| :--- | :--- | :--- |
| 周一至周五 `18:10` | `bigb batch evening` | 主日更 → `adj_factor` 对齐闸门 → 数据质量日报 → 短线日频采集 → 选股/打分/复盘 → 导出 `holidays.json` |
| 每小时 `:10` | `bigb ingest drip-sync` | 免费档 `adj_factor` 缺口滴灌补数（每次最多补 1 天，无缺口时 0 秒空转返回） |
| 周一至周五 `09:20-15:05` 每 5 分钟 | `bigb monitor check-health --heartbeat` | 盯盘心跳死信开关（连续 > 5 分钟无心跳立即推送 Bark 告警） |
| 周一至周五 `18:40` | `bigb monitor check-health --deadline` | 盘后批次完成截止检查（未完成立即推送告警） |
| 每日 `18:50` | `/app/scripts/backup_pg.sh` | PostgreSQL `pg_dump -Fc` 热备至 `workspace/backups/pg/YYYYMMDD.dump`（保留 30 天） |

### Pro / Free 双线切换

修改 `${BIGB_HOME}/config/sources.toml` 中的 `tushare_tier = "pro"` 或 `"free"`（或环境变量 `BIGB_TUSHARE_TIER`）：
- **`pro` 档**：全量 Pro 同步、本地公式交叉校验 `stk_limit`、资金流写 `data/raw/moneyflow/`。
- **`free` 档**：限流单日增量、`stock_basic` 合并保留本地退市股、本地计算 `stk_limit`、通达信/BaoStock 免费指数、东财资金流物理隔离写入 `data/raw/moneyflow_em/`；遇多日断更时由对齐闸门拦住选股，每小时滴灌追平后自动放行。

---

## 4. 三层备份体系（同盘不算备份）

### 第一层：每日 PostgreSQL 热备（30 天滚动）
已由 `crontab.batch` 每日 18:50 自动执行 `/app/scripts/backup_pg.sh`：
```bash
# 手动触发或演练
BIGB_HOME=/vol2/bigb_stock ./scripts/backup_pg.sh --dry-run
```
恢复示例：
```bash
docker exec -i bigb-pg pg_restore -U bigb -d bigb_stock --clean --if-exists < /vol2/bigb_stock/workspace/backups/pg/20261204.dump
```

### 第二层：1TB 专用卷本机快照 / 异盘增量（14 天保留）
- **若 1TB 专用卷文件系统为 `btrfs`**（推荐）：在 fnOS 存储管理中为 `/vol2/bigb_stock` 开启每日 03:00 自动快照，保留 **14 天**（覆盖行情湖 `data/raw/`、`db/`、`workspace/`、`config/`、`skills/`）。
- **若文件系统为 `ext4`**：在 fnOS 计划任务配置每日 `rsync` / `restic` 增量同步至 18TB 池中的**另一块物理磁盘**（例如 `/vol1/backups/bigb_stock_mirror/`）：
  ```bash
  rsync -a --delete --exclude='pgdata/' /vol2/bigb_stock/ /vol1/backups/bigb_stock_mirror/
  ```
  > 注意：不直接冷拷贝运行中的 `pgdata/`，PostgreSQL 始终以第一层 `workspace/backups/pg/*.dump` 为准。

### 第三层：每周加密异地备份
在 fnOS 宿主机计划任务配置每周日 04:00 执行 `scripts/backup_offsite.sh`（将最新 `pg_dump`、`secrets.env`、`config/*.toml`、`skills/` 及案例截图打包并本地 AES-256-CBC/age 加密后推送至另一块物理盘或网盘）：

```bash
export BIGB_HOME=/vol2/bigb_stock
export OFFSITE_RSYNC_TARGET="user@offsite-host:/backups/bigb_stock/"
# 或使用 rclone：export OFFSITE_RCLONE_REMOTE="mycloud:bigb_stock_backups/"
/path/to/bigb_stock_code/scripts/backup_offsite.sh --verify
```

解密校验方法（OpenSSL）：
```bash
openssl enc -d -aes-256-cbc -pbkdf2 -iter 200000 -in bigb_offsite_20261206.tar.gz.enc | tar -tzf -
```
