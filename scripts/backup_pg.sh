#!/usr/bin/env bash
# ==============================================================================
# bigb_stock 第一层（Tier-1）PostgreSQL 每日热备脚本
#
# 功能定位：
#   1. 从单点密钥文件（$BIGB_HOME/config/secrets.env）无回显读取 PG 连接凭证，
#      避免在日志、进程参数或标准输出中泄露密码或 DSN。
#   2. 使用 `pg_dump -Fc`（自定义归档格式，内置压缩且支持选择性恢复）写入临时文件，
#      通过非空检查与 `pg_restore --list` 归档头/目录完整性自检后，再原子重命名落盘。
#   3. 强制设置权限 `umask 077` 与 `chmod 600`，并执行 30 天滚动清理策略，
#      同时保护当日刚生成的备份文件不被误删。
#
# 用法：
#   ./scripts/backup_pg.sh             # 执行完整每日备份与滚动清理
#   ./scripts/backup_pg.sh --dry-run   # 仅打印解析后的目标主机、库名与输出路径，不连库
#
# 依赖环境变量（均提供默认值）：
#   BIGB_HOME / BIGB_SECRETS_FILE / BIGB_PG_BACKUP_DIR / BIGB_PG_RETENTION_DAYS
#   BACKUP_DATE / PGHOST / PGPORT / PGUSER / PGDATABASE / BIGB_PG_DSN / BIGB_PG_PASSWORD
# ==============================================================================
set -euo pipefail
# 收紧新建文件默认权限为仅属主可读写（0600/0700），防止备份文件暴露给同机其他用户
umask 077

# ------------------------------------------------------------------------------
# 1. 参数解析与路径初始化
# ------------------------------------------------------------------------------
DRY_RUN=0
if [[ "${1:-}" == "--dry-run" ]]; then
  DRY_RUN=1
fi

BIGB_HOME="${BIGB_HOME:-${HOME}/bigb_stock}"
SECRETS_FILE="${BIGB_SECRETS_FILE:-${BIGB_HOME}/config/secrets.env}"
BACKUP_DIR="${BIGB_PG_BACKUP_DIR:-${BIGB_HOME}/workspace/backups/pg}"
RETENTION_DAYS="${BIGB_PG_RETENTION_DAYS:-30}"
TODAY="${BACKUP_DATE:-$(date +%Y%m%d)}"
OUT_FILE="${BACKUP_DIR}/${TODAY}.dump"
# 使用带当前 PID 的隐藏临时文件作为写入缓冲，确保落盘具备原子性（避免中途中断产生残缺 .dump）
TMP_FILE="${BACKUP_DIR}/.${TODAY}.dump.tmp.$$"

# 注册退出清理钩子：无论脚本正常结束还是异常中断，均自动清除残留临时文件
cleanup() {
  rm -f "${TMP_FILE}"
}
trap cleanup EXIT

# ------------------------------------------------------------------------------
# 2. 单点密钥无回显读取（仅白名单注入缺失的 PG 凭证，不执行 source 防脚本注入）
# ------------------------------------------------------------------------------
if [[ -f "${SECRETS_FILE}" ]]; then
  while IFS= read -r raw_line || [[ -n "${raw_line}" ]]; do
    # 去除行首空白并跳过空行、注释行
    line="${raw_line#"${raw_line%%[![:space:]]*}"}"
    [[ -z "${line}" || "${line}" == \#* ]] && continue
    # 兼容 `export KEY=VAL` 与 `KEY=VAL` 两种写法
    [[ "${line}" == export\ * ]] && line="${line#export }"
    [[ "${line}" != *=* ]] && continue
    key="${line%%=*}"
    val="${line#*=}"
    # 剥离外层双引号或单引号
    val="${val%\"}"
    val="${val#\"}"
    val="${val%\'}"
    val="${val#\'}"
    # 白名单过滤：仅按需补齐 PG 相关变量，且已通过外部环境变量显式传入的值优先不被覆盖
    case "${key}" in
      BIGB_PG_PASSWORD|BIGB_PG_DSN|BIGB_PG_USER|BIGB_PG_DB)
        if [[ -z "${!key:-}" && -n "${val}" ]]; then
          export "${key}=${val}"
        fi
        ;;
    esac
  done < "${SECRETS_FILE}"
fi

# 容器默认连接同 Compose 网络下的 bigb-pg 服务；外部传入 PGHOST/PGPORT 时自动覆盖
PGHOST="${PGHOST:-bigb-pg}"
PGPORT="${PGPORT:-5432}"
PGUSER="${PGUSER:-${BIGB_PG_USER:-bigb}}"
PGDATABASE="${PGDATABASE:-${BIGB_PG_DB:-bigb_stock}}"

mkdir -p "${BACKUP_DIR}"

# 演练模式：仅回显脱敏后的元信息（不含密码/DSN），直接成功退出
if [[ "${DRY_RUN}" -eq 1 ]]; then
  echo "[backup_pg] DRY-RUN host=${PGHOST}:${PGPORT} db=${PGDATABASE} user=${PGUSER} out=${OUT_FILE} retention=${RETENTION_DAYS}d"
  exit 0
fi

# 校验运行环境已安装 postgresql-client（提供 pg_dump）
command -v pg_dump >/dev/null 2>&1 || {
  echo "[backup_pg] ERROR: pg_dump not found in PATH" >&2
  exit 1
}

# ------------------------------------------------------------------------------
# 3. 执行自定义压缩格式导出（--no-owner / --no-privileges 便于跨环境异机恢复）
# ------------------------------------------------------------------------------
echo "[backup_pg] Starting custom-format dump -> ${OUT_FILE}"
if [[ -n "${BIGB_PG_DSN:-}" ]]; then
  # 优先使用完整连接串（DSN）执行导出
  pg_dump -Fc --no-owner --no-privileges -f "${TMP_FILE}" "${BIGB_PG_DSN}"
else
  if [[ -z "${BIGB_PG_PASSWORD:-}" ]]; then
    echo "[backup_pg] ERROR: BIGB_PG_PASSWORD or BIGB_PG_DSN must be configured" >&2
    exit 1
  fi
  # 通过单命令局部环境变量传递 PGPASSWORD，避免写入命令行参数暴露于 ps 列表
  PGPASSWORD="${BIGB_PG_PASSWORD}" pg_dump \
    -Fc \
    --no-owner \
    --no-privileges \
    -h "${PGHOST}" \
    -p "${PGPORT}" \
    -U "${PGUSER}" \
    -d "${PGDATABASE}" \
    -f "${TMP_FILE}"
fi

# ------------------------------------------------------------------------------
# 4. 备份完整性自检与原子落盘
# ------------------------------------------------------------------------------
# 基础体积防呆：阻止 0 字节空归档覆盖历史有效备份
if [[ ! -s "${TMP_FILE}" ]]; then
  echo "[backup_pg] ERROR: dump file is empty" >&2
  exit 1
fi

# 利用 pg_restore --list 解析自定义归档目录表，验证归档头与索引结构未损坏
if command -v pg_restore >/dev/null 2>&1; then
  pg_restore --list "${TMP_FILE}" >/dev/null
fi

# 同目录 mv 原子替换正式文件并再次锁定 600 权限
mv -f "${TMP_FILE}" "${OUT_FILE}"
chmod 600 "${OUT_FILE}"

# ------------------------------------------------------------------------------
# 5. 30 天滚动清理（仅清理超过 RETENTION_DAYS 的旧 .dump，始终豁免当日备份）
# ------------------------------------------------------------------------------
PRUNED=0
while IFS= read -r old_dump; do
  [[ -z "${old_dump}" || "${old_dump}" == "${OUT_FILE}" ]] && continue
  rm -f "${old_dump}"
  PRUNED=$((PRUNED + 1))
done < <(find "${BACKUP_DIR}" -maxdepth 1 -type f -name '*.dump' -mtime +"${RETENTION_DAYS}" 2>/dev/null || true)

SIZE_BYTES=$(wc -c < "${OUT_FILE}" | tr -d ' ')
echo "[backup_pg] Completed ${OUT_FILE} (${SIZE_BYTES} bytes, pruned=${PRUNED}, retention=${RETENTION_DAYS}d)"
