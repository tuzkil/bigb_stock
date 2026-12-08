/**
 * @fileoverview 系统运维状态监控、外部通道绑定与自选批量导入/导出视图模块。
 *
 * 模块定位：
 *   - 对应暗色 Web 终端的「系统管理」视图（`#view-system`）。
 *   - 聚合展示五大运维面板：
 *     1. 行情湖各 Parquet 分区健康度、股票维表计数、公网访问守卫状态与 `bigb-monitor` 心跳；
 *     2. 已加载 DatasetPlugin 插件清单；
 *     3. 双槽位 LLM（`CHAT` / `VISION`）活跃配置与模型自动发现列表；
 *     4. 微信官方 ClawBot iLink 扫码绑定与状态轮询；
 *     5. 同花顺云端自选股 Fernet 加密 Cookie 托管（提交后立即清空明文输入框且后端永不回显）、
 *        单向增量同步触发，以及本地 `manual_watch.json` 原子导出与“先零写入差异预览、再确认入库”的批量导入工作流。
 *
 * 依赖的 API / DOM 契约：
 *   - API：`systemStatus`、`systemPlugins`、`llmModels`、`wechat*`、`ths*`、`exportWatchlist`、
 *     `importPreviewWatchlist`、`upsertWatch`。
 *   - DOM：`#sys-lake-table`、`#sys-plugins-list`、`#sys-models-list`、`#sys-wechat-status`、
 *     `#wx-qr-display`、`#sys-ths-status`、`#ths-cookie-input`、`#watch-import-json`、
 *     `#watch-import-diff-out`、`#btn-watch-import-apply` 及对应操作按钮。
 */
import { api, escHtml, showToast } from "./api.js?v=20261208c";

/**
 * 系统管理与外部通道同步视图控制器。
 */
export class SystemView {
  /**
   * @param {object} [opts={}]
   * @param {Function|null} [opts.onWatchlistChanged=null] 自选发生同步或批量导入后通知外部刷新回调
   */
  constructor({ onWatchlistChanged = null } = {}) {
    this.onWatchlistChanged = onWatchlistChanged;
    /** 最近一次向微信 iLink 申请的二维码凭证 ID，供手动轮询确认使用 */
    this.lastWxQrcode = "";
    /** 通过零写入导入预览校验的待落库自选数组缓存 */
    this.previewItems = [];
    this._bindEvents();
  }

  /** 绑定刷新、微信绑定、同花顺 Cookie/同步以及自选导入导出全部交互按钮。 */
  _bindEvents() {
    document.getElementById("btn-sys-refresh")?.addEventListener("click", () => this.loadAll());
    document.getElementById("btn-wx-qrcode")?.addEventListener("click", () => this._getWechatQr());
    document.getElementById("btn-wx-poll")?.addEventListener("click", () => this._pollWechatQr());
    document.getElementById("btn-ths-save-cookie")?.addEventListener("click", () => this._saveThsCookie());
    document.getElementById("btn-ths-sync-now")?.addEventListener("click", () => this._syncThsNow());
    document.getElementById("btn-watch-export-now")?.addEventListener("click", () => this._exportWatchlist());
    document.getElementById("btn-watch-import-preview")?.addEventListener("click", () => this._previewImport());
    document.getElementById("btn-watch-import-apply")?.addEventListener("click", () => this._applyImport());
  }

  /** 并发拉取系统状态、插件清单、LLM 模型配置、微信通道与同花顺通道状态，各自独立容错渲染。 */
  async loadAll() {
    const [statusRes, pluginRes, modelRes, wxRes, thsRes] = await Promise.allSettled([
      api.systemStatus(),
      api.systemPlugins(false),
      api.llmModels("all"),
      api.wechatStatus(),
      api.thsStatus(),
    ]);

    if (statusRes.status === "fulfilled") this._renderStatus(statusRes.value);
    if (pluginRes.status === "fulfilled") this._renderPlugins(pluginRes.value);
    if (modelRes.status === "fulfilled") this._renderModels(modelRes.value);
    if (wxRes.status === "fulfilled") this._renderWechatStatus(wxRes.value);
    if (thsRes.status === "fulfilled") this._renderThsStatus(thsRes.value);
  }

  /**
   * 渲染系统总览卡片（Tier 档位、LAN/公网安全守卫、维表/自选计数、盯盘心跳）与行情湖 Parquet 分区状态表。
   * @param {object} st `/api/v1/system/status` 响应体
   */
  _renderStatus(st) {
    const tierBadge = document.getElementById("nav-tier-badge");
    if (tierBadge && st.tier) tierBadge.textContent = String(st.tier).toUpperCase();

    const box = document.getElementById("sys-lake-table");
    if (!box) return;
    const tablesObj = st.tables || st.datasets || {};
    const rows = Object.entries(tablesObj);
    const hb = st.monitor_heartbeat || {};
    const summaryHtml = `
      <div class="mini-card mono" style="margin-bottom:8px;">
        <div>Tier: <b>${escHtml(st.tier || "--")}</b> · 公网访问: <b>${st.web_public_enabled ? "OPEN" : "LAN ONLY"}</b></div>
        <div>股票维表: <b>${escHtml(st.stocks_dim_listed ?? 0)}</b>/${escHtml(st.stocks_dim_total ?? 0)} · 盯盘启用: <b>${escHtml(st.watchlist_enabled ?? 0)}</b>/${escHtml(st.watchlist_count ?? 0)}</div>
        <div>盯盘心跳: ${escHtml(hb.status || hb.updated_at || "未启动")}</div>
      </div>`;

    if (!rows.length) {
      box.innerHTML = summaryHtml + '<div class="empty-hint">暂无 Parquet 表状态</div>';
      return;
    }

    box.innerHTML =
      summaryHtml +
      `<table class="mono">
        <thead><tr><th>数据表</th><th>最新日期</th><th>分区数</th></tr></thead>
        <tbody>
          ${rows
            .map(([name, info]) => {
              const latest = info?.latest_date || info?.latest || "--";
              const cnt = info?.partition_count ?? info?.count ?? 0;
              return `<tr><td>${escHtml(name)}</td><td>${escHtml(latest)}</td><td>${escHtml(cnt)}</td></tr>`;
            })
            .join("")}
        </tbody>
      </table>`;
  }

  /**
   * 渲染已注册的数据集插件卡片清单。
   * @param {object} res `/api/v1/system/plugins` 响应体
   */
  _renderPlugins(res) {
    const box = document.getElementById("sys-plugins-list");
    if (!box) return;
    const list = res.plugins || [];
    if (!list.length) {
      box.innerHTML = '<div class="empty-hint">未发现已加载插件</div>';
      return;
    }
    box.innerHTML = list
      .map(
        (p) => `
      <div class="mini-card">
        <div class="row-between">
          <strong>${escHtml(p.name || p.id || "plugin")}</strong>
          <span class="badge badge-accent">${escHtml(p.kind || p.plugin_type || "plugin")}</span>
        </div>
        <div class="muted small mono">${escHtml((p.datasets || []).join(", ") || p.version || "")}</div>
      </div>`
      )
      .join("");
  }

  /**
   * 渲染双槽位 LLM（文本复盘 CHAT / 视觉识图 VISION）的当前激活提供商、模型名与思考深度配置。
   * @param {object} res `/api/v1/llm/models` 响应体
   */
  _renderModels(res) {
    const box = document.getElementById("sys-models-list");
    if (!box) return;
    const cfg = res.active_config || {};
    const chat = cfg.chat || {};
    const vision = cfg.vision || {};
    const discovered = res.models || {};
    const chatList = Array.isArray(discovered) ? discovered : discovered.chat || [];
    const visionList = Array.isArray(discovered) ? [] : discovered.vision || [];
    box.innerHTML = `
      <div class="mini-card mono">
        <div><strong>CHAT 槽位：</strong>${escHtml(chat.provider || "--")} / ${escHtml(chat.model || "--")} (${escHtml(chat.thinking_level || "off")})</div>
        <div class="muted small">可用模型：${escHtml(chatList.slice(0, 6).join(", ") || "--")}</div>
      </div>
      <div class="mini-card mono">
        <div><strong>VISION 槽位：</strong>${escHtml(vision.provider || "--")} / ${escHtml(vision.model || "--")} (${escHtml(vision.thinking_level || "off")})</div>
        <div class="muted small">可用模型：${escHtml(visionList.slice(0, 6).join(", ") || "--")}</div>
      </div>`;
  }

  /**
   * 渲染微信 ClawBot iLink 通道当前绑定状态。
   * @param {object} st `/api/v1/channels/wechat/status` 响应体
   */
  _renderWechatStatus(st) {
    const box = document.getElementById("sys-wechat-status");
    if (!box) return;
    const isBound = Boolean(st.connected || st.bound || st.has_token);
    const acct = st.user_id || st.account_id || st.bot_id || "--";
    const statusCls = isBound ? "down" : "muted";
    const pollerTag = st.bot_poller_running ? " · 7×24 后台监听中" : "";
    box.innerHTML = `
      <div class="mono">绑定状态：<b class="${statusCls}">${isBound ? `已绑定 ✅${pollerTag}` : "未绑定"}</b></div>
      <div class="muted small mono">Account: ${escHtml(acct)} · Bot: ${escHtml(st.bot_id || "--")} · Base: ${escHtml(st.base_url || "--")}</div>`;
  }

  /** 向后端申请微信 iLink 扫码登录二维码，离线渲染可扫图像并启动串行长轮询（避免并发轰炸）。 */
  async _getWechatQr() {
    const box = document.getElementById("wx-qr-display");
    this._wxPollSeq = (this._wxPollSeq || 0) + 1;
    const pollSeq = this._wxPollSeq;
    try {
      const res = await api.wechatQrcode();
      this.lastWxQrcode = res.qrcode || "";
      const imgSrc = res.qrcode_svg_data_uri || (String(res.qrcode_img_content || "").startsWith("data:image/") ? res.qrcode_img_content : "");
      if (box) {
        box.classList.remove("hidden");
        const qrImgHtml = imgSrc
          ? `<div style="margin:10px 0;"><img src="${escHtml(imgSrc)}" alt="微信 ClawBot 扫码绑定" style="width:210px;height:210px;border-radius:8px;background:#fff;padding:8px;display:block;" /></div>`
          : "";
        box.innerHTML = `
          <div><strong>请使用手机微信扫描下方二维码并点击「确认登录」：</strong></div>
          ${qrImgHtml}
          <div class="muted small mono" id="wx-qr-poll-hint">等待手机微信扫码确认（自动长轮询检测中）...</div>
          <div class="muted small mono" style="margin-top:4px;word-break:break-all;opacity:0.75;">${escHtml(res.qrcode_img_content || res.qrcode || "")}</div>`;
      }
      showToast("已生成微信 iLink 绑定二维码，请直接用手机微信扫码");

      // 串行长轮询（每次等上一次返回后再发起下一次，完美匹配腾讯 iLink 长轮询语义）
      (async () => {
        for (let round = 0; round < 30; round++) {
          if (this._wxPollSeq !== pollSeq || !this.lastWxQrcode) return;
          try {
            const poll = await api.wechatPoll(this.lastWxQrcode);
            if (this._wxPollSeq !== pollSeq) return;
            const hintEl = document.getElementById("wx-qr-poll-hint");
            const s = String(poll.status || "wait").toLowerCase();
            if (s === "scaned" || s === "scanned") {
              if (hintEl) hintEl.textContent = "📱 已扫码，请在手机微信上点击「确认登录」...";
            } else if (s === "confirmed") {
              if (hintEl) hintEl.textContent = "✅ 微信 ClawBot 绑定成功！凭证已 Fernet 加密落盘。";
              showToast("微信 ClawBot 绑定成功！");
              const st = await api.wechatStatus();
              this._renderWechatStatus(st);
              return;
            } else if (s === "expired") {
              if (hintEl) hintEl.textContent = "⚠️ 二维码已过期，请重新点击「获取绑定二维码」。";
              return;
            }
          } catch {
            // 忽略单次网络抖动，稍后继续
          }
          await new Promise((r) => setTimeout(r, 1200));
        }
      })();
    } catch (err) {
      showToast(`获取微信二维码失败：${err.message}`, true);
    }
  }

  /** 手动轮询微信 iLink 扫码确认状态，并在完成后刷新通道绑定信息展示。 */
  async _pollWechatQr() {
    if (!this.lastWxQrcode) {
      showToast("请先点击「获取绑定二维码」", true);
      return;
    }
    try {
      const res = await api.wechatPoll(this.lastWxQrcode);
      showToast(`微信扫码状态：${res.status || "unknown"}`);
      const st = await api.wechatStatus();
      this._renderWechatStatus(st);
      if (String(res.status || "").toLowerCase() === "confirmed") {
        this._wxPollSeq = (this._wxPollSeq || 0) + 1;
      }
    } catch (err) {
      showToast(`轮询失败：${err.message}`, true);
    }
  }

  /**
   * 渲染同花顺云端自选通道运行态（正常/Cookie 失效/未配置、最近同步时间与脱敏错误摘要）。
   * @param {object} st `/api/v1/channels/ths/status` 响应体
   */
  _renderThsStatus(st) {
    const box = document.getElementById("sys-ths-status");
    if (!box) return;
    const statusCls = st.status === "active" ? "down" : st.status === "expired" ? "up" : "muted";
    box.innerHTML = `
      <div class="mono">状态：<b class="${statusCls}">${escHtml(st.status || "unconfigured")}</b> · Cookie：${st.has_cookie ? "已加密保存" : "未配置"}</div>
      <div class="muted small mono">最近同步：${escHtml(st.last_sync_at || "--")} · 同步数：${escHtml(st.synced_count ?? 0)}</div>
      ${st.last_error ? `<div class="error-text small">${escHtml(st.last_error)}</div>` : ""}`;
  }

  /**
   * 将粘贴的同花顺浏览器 Cookie 提交后端经 Fernet 对称加密落库；
   * 成功后立刻清空前端输入框，严格遵守“永不回显敏感凭证”安全红线。
   */
  async _saveThsCookie() {
    const input = document.getElementById("ths-cookie-input");
    const cookie = input?.value.trim() || "";
    if (!cookie) {
      showToast("请先粘贴同花顺 Cookie", true);
      return;
    }
    try {
      const res = await api.thsSaveCookie(cookie);
      if (input) input.value = "";
      this._renderThsStatus(res.status || res);
      showToast("同花顺 Cookie 已通过 Fernet 加密入库（不回显明文）");
    } catch (err) {
      showToast(`保存同花顺 Cookie 失败：${err.message}`, true);
    }
  }

  /** 触发同花顺云端自选单向增量同步（含软停用保护），成功后通知看盘页刷新自选列表。 */
  async _syncThsNow() {
    try {
      const res = await api.thsSync();
      const st = await api.thsStatus();
      this._renderThsStatus(st);
      if (res.ok) {
        // 兼容后端返回列表或整数计数的两种响应形态
        const addedCnt = Array.isArray(res.added) ? res.added.length : Number(res.added || 0);
        const reactCnt = Array.isArray(res.reactivated) ? res.reactivated.length : Number(res.reactivated || 0);
        const disCnt = Array.isArray(res.soft_disabled) ? res.soft_disabled.length : Number(res.soft_disabled || 0);
        showToast(`同花顺同步完成：新增 ${addedCnt}，恢复 ${reactCnt}，软停用 ${disCnt}`);
        if (this.onWatchlistChanged) this.onWatchlistChanged();
      } else {
        showToast(`同花顺同步异常：${res.error || res.status}`, true);
      }
    } catch (err) {
      showToast(`同花顺同步失败：${err.message}`, true);
    }
  }

  /** 手动触发 PostgreSQL 自选表原子导出至 `$BIGB_HOME/workspace/manual_watch.json`，供 `bigb-monitor` 热加载。 */
  async _exportWatchlist() {
    try {
      const res = await api.exportWatchlist();
      showToast(`已原子导出 ${res.count ?? 0} 条自选至 ${res.path || "manual_watch.json"}`);
    } catch (err) {
      showToast(`导出失败：${err.message}`, true);
    }
  }

  /**
   * 批量导入第一步（零写入预检）：解析用户输入的 JSON 并调用 `/api/v1/watchlist/import-preview`，
   * 展示新增/更新/无变化/无效明细表，预览通过后才解锁“确认应用导入”按钮。
   */
  async _previewImport() {
    const raw = document.getElementById("watch-import-json")?.value.trim() || "";
    const out = document.getElementById("watch-import-diff-out");
    const applyBtn = document.getElementById("btn-watch-import-apply");
    let parsed;
    try {
      parsed = JSON.parse(raw);
    } catch (err) {
      showToast(`JSON 解析失败：${err.message}`, true);
      return;
    }
    // 兼容裸数组 `[...]` 以及 `{ items: [...] }` / `{ symbols: [...] }`（manual_watch.json 格式）
    const items = Array.isArray(parsed) ? parsed : parsed.items || parsed.symbols || [];
    if (!Array.isArray(items) || !items.length) {
      showToast("导入内容必须为非空 JSON 数组", true);
      return;
    }
    try {
      const diff = await api.importPreviewWatchlist(items);
      const summary = diff.summary || {};
      const entries = diff.items || diff.diff || [];
      this.previewItems = items;
      if (applyBtn) applyBtn.disabled = !items.length;
      if (out) {
        out.innerHTML = `
          <div class="mini-card mono" style="margin-bottom:6px;">
            预览完成（0 写入）：新增 <b>${escHtml(summary.create ?? 0)}</b> · 更新 <b>${escHtml(summary.update ?? 0)}</b> · 无变化 <b>${escHtml(summary.unchanged ?? 0)}</b> · 无效 <b>${escHtml(summary.invalid ?? 0)}</b>
          </div>
          <table class="mono">
            <thead><tr><th>代码</th><th>动作</th><th>变更字段 / 错误</th></tr></thead>
            <tbody>
              ${entries
                .slice(0, 50)
                .map((r) => {
                  const detail = r.error || (r.changes ? Object.keys(r.changes).join(", ") : "--");
                  return `<tr><td>${escHtml(r.full_code || r.code || "")}</td><td>${escHtml(r.action || "")}</td><td>${escHtml(detail)}</td></tr>`;
                })
                .join("")}
            </tbody>
          </table>`;
      }
    } catch (err) {
      showToast(`导入预览失败：${err.message}`, true);
    }
  }

  /**
   * 批量导入第二步（确认执行）：逐条调用 `upsertWatch`（标记 `actor: "web"` 写入审计日志），
   * 单条失败不影响其余条目；执行完毕立即清空暂存队列并重新禁用应用按钮防止重复提交。
   */
  async _applyImport() {
    if (!this.previewItems.length) return;
    let okCount = 0;
    let errCount = 0;
    for (const item of this.previewItems) {
      try {
        await api.upsertWatch({ ...item, actor: "web" });
        okCount++;
      } catch {
        errCount++;
      }
    }
    const applyBtn = document.getElementById("btn-watch-import-apply");
    if (applyBtn) applyBtn.disabled = true;
    this.previewItems = [];
    showToast(`批量写入完成：成功 ${okCount}，失败 ${errCount}`, errCount > 0);
    if (this.onWatchlistChanged) this.onWatchlistChanged();
  }
}
