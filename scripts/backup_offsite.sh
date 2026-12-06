#!/usr/bin/env bash
# ==============================================================================
# bigb_stock 第三层（Tier-3）端到端加密异地灾备脚本
#
# 功能定位：
#   1. 打包高价值不可再生个人资产：最新一份 PostgreSQL 备份（*.dump）、
#      单点密钥文件（config/secrets.env）、运行期配置（config/*.toml）、
#      个人复盘技能目录（skills/）及经典案例截图（workspace/case_images/）；
#      刻意排除体积庞大且可重新拉取的原始行情湖（data/raw/），控制异地传输体积。
#   2. 本地先加密再出网：优先使用非对称公钥工具 `age`（无私钥落盘风险），
#      若未配置则回退至 OpenSSL AES-256-CBC + PBKDF2（20 万次迭代 + 随机盐）。
#   3. 支持 `--verify` 解密流式解包自检、生成 `.sha256` 完整性摘要文件、
#      按需触发 rsync / rclone 异地同步钩子，并对本地暂存区保留最近 N 份滚动副本。
#
# 用法：
#   ./scripts/backup_offsite.sh            # 执行打包、加密、摘要与异地同步
#   ./scripts/backup_offsite.sh --dry-run  # 演练模式：打印加密方式、待打包条目与同步目标
#   ./scripts/backup_offsite.sh --verify   # OpenSSL 加密后执行流式解密 + `tar -tzf` 完整性校验
# ==============================================================================
set -euo pipefail
# 强制最小权限掩码，确保明文临时压缩包与密文包仅属主可访问（0600）
umask 077

# ------------------------------------------------------------------------------
# 1. 命令行选项解析（支持 --dry-run 与 --verify 组合）
# ------------------------------------------------------------------------------
DRY_RUN=0
VERIFY=0
for arg in "$@"; do
  case "${arg}" in
    --dry-run) DRY_RUN=1 ;;
    --verify) VERIFY=1 ;;
    *)
      echo "[backup_offsite] Unknown option: ${arg}" >&2
      exit 2
      ;;
  esac
done

BIGB_HOME="${BIGB_HOME:-${HOME}/bigb_stock}"
SECRETS_FILE="${BIGB_SECRETS_FILE:-${BIGB_HOME}/config/secrets.env}"
STAGING_DIR="${BIGB_OFFSITE_STAGING_DIR:-${BIGB_HOME}/workspace/backups/offsite}"
TODAY="${BACKUP_DATE:-$(date +%Y%m%d)}"
# 本地异地备份暂存目录默认保留最近 12 份（例如按周备份可覆盖约 3 个月）
RETENTION_COPIES="${BIGB_OFFSITE_RETENTION_COPIES:-12}"

# ------------------------------------------------------------------------------
# 2. 单点密钥无回显读取（仅白名单加载加密口令、age 公钥与远端同步目标）
# ------------------------------------------------------------------------------
if [[ -f "${SECRETS_FILE}" ]]; then
  while IFS= read -r raw_line || [[ -n "${raw_line}" ]]; do
    line="${raw_line#"${raw_line%%[![:space:]]*}"}"
    [[ -z "${line}" || "${line}" == \#* ]] && continue
    [[ "${line}" == export\ * ]] && line="${line#export }"
    [[ "${line}" != *=* ]] && continue
    key="${line%%=*}"
    val="${line#*=}"
    val="${val%\"}"
    val="${val#\"}"
    val="${val%\'}"
    val="${val#\'}"
    # 仅加载加密与异地传输所需白名单字段，外部已注入的环境变量优先级更高
    case "${key}" in
      BIGB_BACKUP_PASSPHRASE|BIGB_BACKUP_AGE_RECIPIENT|OFFSITE_RSYNC_TARGET|OFFSITE_RCLONE_REMOTE)
        if [[ -z "${!key:-}" && -n "${val}" ]]; then
          export "${key}=${val}"
        fi
        ;;
    esac
  done < "${SECRETS_FILE}"
fi

# ------------------------------------------------------------------------------
# 3. 收集 BIGB_HOME 下的相对备份清单（仅采集实际存在的资产路径）
# ------------------------------------------------------------------------------
ITEMS=()
[[ -f "${BIGB_HOME}/config/secrets.env" ]] && ITEMS+=("config/secrets.env")
for cfg in settings.toml sources.toml mcp_servers.toml stock_archetypes.toml; do
  [[ -f "${BIGB_HOME}/config/${cfg}" ]] && ITEMS+=("config/${cfg}")
done
[[ -d "${BIGB_HOME}/skills" ]] && ITEMS+=("skills")
[[ -d "${BIGB_HOME}/workspace/case_images" ]] && ITEMS+=("workspace/case_images")

# 仅纳入最新日期的一份 PostgreSQL 自定义归档，避免将历史 30 天备份重复打包放大体积
LATEST_DUMP=""
if [[ -d "${BIGB_HOME}/workspace/backups/pg" ]]; then
  LATEST_DUMP="$(find "${BIGB_HOME}/workspace/backups/pg" -maxdepth 1 -type f -name '*.dump' 2>/dev/null | sort | tail -n 1 || true)"
  if [[ -n "${LATEST_DUMP}" ]]; then
    ITEMS+=("workspace/backups/pg/$(basename "${LATEST_DUMP}")")
  fi
fi

if [[ "${#ITEMS[@]}" -eq 0 ]]; then
  echo "[backup_offsite] ERROR: no backup sources found under ${BIGB_HOME}" >&2
  exit 1
fi

# ------------------------------------------------------------------------------
# 4. 选择本地加密引擎：优先 age 非对称公钥加密，缺失时回退至 OpenSSL 对称加密
# ------------------------------------------------------------------------------
METHOD=""
if [[ -n "${BIGB_BACKUP_AGE_RECIPIENT:-}" ]] && command -v age >/dev/null 2>&1; then
  METHOD="age"
  ENC_EXT="tar.gz.age"
elif command -v openssl >/dev/null 2>&1; then
  METHOD="openssl"
  ENC_EXT="tar.gz.enc"
else
  echo "[backup_offsite] ERROR: neither age nor openssl is available for encryption" >&2
  exit 1
fi

mkdir -p "${STAGING_DIR}"
OUT_FILE="${STAGING_DIR}/bigb_offsite_${TODAY}.${ENC_EXT}"
# 为明文 tar.gz 与加密中途产物分别创建唯一临时文件，并通过 trap 确保退出必清理
TMP_TAR="$(mktemp "${STAGING_DIR}/.bigb_offsite.${TODAY}.XXXXXX.tar.gz")"
TMP_ENC="${OUT_FILE}.tmp.$$"

cleanup() {
  rm -f "${TMP_TAR}" "${TMP_ENC}"
}
trap cleanup EXIT

# 演练模式：仅展示加密方案、输出路径、打包条目与远端目标状态，不实际写包或上传
if [[ "${DRY_RUN}" -eq 1 ]]; then
  echo "[backup_offsite] DRY-RUN method=${METHOD} out=${OUT_FILE} items=(${ITEMS[*]}) rsync=${OFFSITE_RSYNC_TARGET:-unset} rclone=${OFFSITE_RCLONE_REMOTE:-unset}"
  exit 0
fi

# ------------------------------------------------------------------------------
# 5. 相对路径归档打包与本地强加密
# ------------------------------------------------------------------------------
# 使用 -C 切换根路径后按相对路径打包，确保异机解包时可直接还原至任意 BIGB_HOME
tar -czf "${TMP_TAR}" -C "${BIGB_HOME}" "${ITEMS[@]}"

if [[ "${METHOD}" == "age" ]]; then
  # age 公钥加密模式：备份端仅需公钥，无需保存解密私钥，降低 NAS 被攻破后的泄露面
  age -r "${BIGB_BACKUP_AGE_RECIPIENT}" -o "${TMP_ENC}" "${TMP_TAR}"
else
  if [[ -z "${BIGB_BACKUP_PASSPHRASE:-}" ]]; then
    echo "[backup_offsite] ERROR: set BIGB_BACKUP_PASSPHRASE (or BIGB_BACKUP_AGE_RECIPIENT + age)" >&2
    exit 1
  fi
  # OpenSSL 对称加密：采用 AES-256-CBC + PBKDF2(200000 轮) + 随机盐，并通过 env: 传参避免口令出现在进程列表中
  openssl enc -aes-256-cbc -pbkdf2 -iter 200000 -salt \
    -in "${TMP_TAR}" \
    -out "${TMP_ENC}" \
    -pass env:BIGB_BACKUP_PASSPHRASE
fi

# 可选回读自检：对 OpenSSL 产物执行内存管道解密并列出 tar 目录，确认密文与压缩流均可完整恢复
if [[ "${VERIFY}" -eq 1 && "${METHOD}" == "openssl" ]]; then
  openssl enc -d -aes-256-cbc -pbkdf2 -iter 200000 \
    -in "${TMP_ENC}" \
    -pass env:BIGB_BACKUP_PASSPHRASE | tar -tzf - >/dev/null
fi

# 立即销毁含明文密钥的临时压缩包，再将加密成品原子重命名落盘并锁定 600 权限
rm -f "${TMP_TAR}"
mv -f "${TMP_ENC}" "${OUT_FILE}"
chmod 600 "${OUT_FILE}"

# ------------------------------------------------------------------------------
# 6. 生成 SHA-256 完整性校验摘要（兼容 Linux sha256sum 与 macOS shasum）
# ------------------------------------------------------------------------------
if command -v sha256sum >/dev/null 2>&1; then
  sha256sum "${OUT_FILE}" > "${OUT_FILE}.sha256"
elif command -v shasum >/dev/null 2>&1; then
  shasum -a 256 "${OUT_FILE}" > "${OUT_FILE}.sha256"
fi
chmod 600 "${OUT_FILE}.sha256" 2>/dev/null || true

# ------------------------------------------------------------------------------
# 7. 异地加密同步传输钩子（仅上传密文与 .sha256，支持 rsync 与 rclone 并存）
# ------------------------------------------------------------------------------
if [[ -n "${OFFSITE_RSYNC_TARGET:-}" ]]; then
  command -v rsync >/dev/null 2>&1 || { echo "[backup_offsite] ERROR: rsync not found" >&2; exit 1; }
  rsync -az --chmod=F600 "${OUT_FILE}" "${OUT_FILE}.sha256" "${OFFSITE_RSYNC_TARGET}"
  echo "[backup_offsite] Synced encrypted archive via rsync -> ${OFFSITE_RSYNC_TARGET}"
fi

if [[ -n "${OFFSITE_RCLONE_REMOTE:-}" ]]; then
  command -v rclone >/dev/null 2>&1 || { echo "[backup_offsite] ERROR: rclone not found" >&2; exit 1; }
  rclone copy "${OUT_FILE}" "${OFFSITE_RCLONE_REMOTE}"
  [[ -f "${OUT_FILE}.sha256" ]] && rclone copy "${OUT_FILE}.sha256" "${OFFSITE_RCLONE_REMOTE}"
  echo "[backup_offsite] Synced encrypted archive via rclone -> ${OFFSITE_RCLONE_REMOTE}"
fi

if [[ -z "${OFFSITE_RSYNC_TARGET:-}" && -z "${OFFSITE_RCLONE_REMOTE:-}" ]]; then
  echo "[backup_offsite] Encrypted bundle staged locally at ${OUT_FILE} (set OFFSITE_RSYNC_TARGET or OFFSITE_RCLONE_REMOTE to push offsite)"
fi

# ------------------------------------------------------------------------------
# 8. 本地暂存区按份数滚动清理（按文件名日期升序淘汰超出 RETENTION_COPIES 的旧密文及摘要）
# ------------------------------------------------------------------------------
EXISTING_COUNT="$(find "${STAGING_DIR}" -maxdepth 1 -type f \( -name 'bigb_offsite_*.tar.gz.enc' -o -name 'bigb_offsite_*.tar.gz.age' \) | wc -l | tr -d ' ')"
if [[ "${EXISTING_COUNT}" -gt "${RETENTION_COPIES}" ]]; then
  DROP_N=$((EXISTING_COUNT - RETENTION_COPIES))
  while IFS= read -r stale; do
    [[ -z "${stale}" ]] && continue
    rm -f "${stale}" "${stale}.sha256"
  done < <(find "${STAGING_DIR}" -maxdepth 1 -type f \( -name 'bigb_offsite_*.tar.gz.enc' -o -name 'bigb_offsite_*.tar.gz.age' \) | sort | head -n "${DROP_N}")
fi

SIZE_BYTES=$(wc -c < "${OUT_FILE}" | tr -d ' ')
echo "[backup_offsite] Done: ${OUT_FILE} (${SIZE_BYTES} bytes, method=${METHOD}, items=${#ITEMS[@]})"
