/**
 * @fileoverview 暗色 TradingView 风格核心「自选看盘」三栏工作台视图模块。
 *
 * 模块定位：
 *   - 对应 Web 终端默认主视图（`#view-terminal`），在桌面端呈现三栏布局（左栏自选分组与标的搜索、
 *     中栏多周期全颗粒度 K 线与多实例指标预设工具栏、右栏标的画像/自选风控价位/AI 复盘/经典案例沉淀），
 *     在移动端通过 `#terminal-mobile-tabs` 切换单栏面板。
 *   - 支持多实例指标组合（默认双布林带 `BOLL(20,2)` + `BOLL(20,1)` + `EMA(20)` + `ATR_PCT(14)`）、
 *     任意周期重采样（如 `8m`、`12m`、`3D`、`1W`、`1M`）、动态前复权/后复权/不复权切换、
 *     高清暗色 PNG 一键下载、自选价位线实时落图、两段隔离 AI 复盘与显式 Wind 公告/研报扫雷。
 *
 * 依赖的 API / DOM 契约：
 *   - API：`listWatchlist`、`upsertWatch`、`deleteWatch`、`searchStocks`、`stockProfile`、`getBars`、
 *     `downloadChartPng`、`listPresets`、`upsertPreset`、`runIndicators`、`listSkills`、`aiReview`、
 *     `windCheck`、`createCase`。
 *   - DOM：`#terminal-grid`、`#terminal-chart-main`、`#terminal-chart-subpanes`、`#terminal-ohlc-hud`、
 *     `#watch-group-bar`、`#watch-list`、`#stock-search-input`、`#tf-pills`、`#adj-pills`、`#preset-select`、
 *     `#active-ind-chips`、`#watch-edit-form`、`#ai-review-output`、`#save-case-form` 等。
 */
import { api, escHtml, parseSymbol, showToast } from "./api.js?v=20261208c";
import { TerminalChartController } from "./chart.js?v=20261208c";
import { ChartDrawingLayer } from "./drawings.js?v=20261208c";

/**
 * 零外部依赖的 XSS 安全行内 Markdown 渲染（先全量 HTML 转义再替换安全标签）。
 * 支持行内代码、加粗、斜体与 Wind `[W1]` 溯源角标高亮。
 */
function renderInlineMarkdown(raw) {
  const codeSpans = [];
  const escaped = escHtml(raw ?? "");
  let text = escaped.replace(/`([^`\n]+)`/g, (_m, code) => {
    const idx = codeSpans.length;
    codeSpans.push(`<code class="md-inline-code mono">${code}</code>`);
    return `\u0000CODE${idx}\u0000`;
  });
  text = text.replace(/\*\*([^*\n]+?)\*\*/g, '<strong class="md-strong">$1</strong>');
  text = text.replace(/(^|[^*])\*([^*\n]+?)\*(?!\*)/g, "$1<em>$2</em>");
  text = text.replace(/\[(W\d+)\]/g, '<span class="wind-cite-pill mono">[$1]</span>');
  return text.replace(/\u0000CODE(\d+)\u0000/g, (_m, i) => codeSpans[Number(i)] || "");
}

/**
 * 零依赖 XSS 安全块级 Markdown 渲染器（适配暗色量化终端卡片风格）。
 * 支持标题（#～####）、分隔线、无序/有序列表、引用块、代码块与 Markdown 表格。
 */
function renderSafeMarkdown(mdText) {
  const src = String(mdText || "").replace(/\r\n/g, "\n").trim();
  if (!src) return '<p class="md-p muted">(无 AI 输出)</p>';

  const lines = src.split("\n");
  const out = [];
  let i = 0;

  while (i < lines.length) {
    const line = lines[i];
    const trimmed = line.trim();

    if (!trimmed) {
      i += 1;
      continue;
    }

    // 1. 围栏代码块 ```
    if (trimmed.startsWith("```")) {
      const codeLines = [];
      i += 1;
      while (i < lines.length && !lines[i].trim().startsWith("```")) {
        codeLines.push(escHtml(lines[i]));
        i += 1;
      }
      if (i < lines.length) i += 1;
      out.push(`<pre class="md-code-block mono"><code>${codeLines.join("\n")}</code></pre>`);
      continue;
    }

    // 2. 分隔线 --- / *** / ___
    if (/^(-{3,}|\*{3,}|_{3,})$/.test(trimmed)) {
      out.push('<hr class="md-hr" />');
      i += 1;
      continue;
    }

    // 3. 标题 # / ## / ### / ####
    const hMatch = trimmed.match(/^(#{1,4})\s+(.+)$/);
    if (hMatch) {
      const level = Math.min(4, hMatch[1].length);
      out.push(`<h${level} class="md-h${level}">${renderInlineMarkdown(hMatch[2])}</h${level}>`);
      i += 1;
      continue;
    }

    // 4. 引用块 >
    if (trimmed.startsWith(">")) {
      const qLines = [];
      while (i < lines.length && lines[i].trim().startsWith(">")) {
        qLines.push(renderInlineMarkdown(lines[i].trim().replace(/^>\s?/, "")));
        i += 1;
      }
      out.push(`<blockquote class="md-quote">${qLines.join("<br />")}</blockquote>`);
      continue;
    }

    // 5. Markdown 表格 | a | b |
    if (
      trimmed.startsWith("|") &&
      i + 1 < lines.length &&
      /^\|?[\s:-]+\|[\s|:-]*$/.test(lines[i + 1].trim())
    ) {
      const splitRow = (r) =>
        r
          .trim()
          .replace(/^\|/, "")
          .replace(/\|$/, "")
          .split("|")
          .map((c) => renderInlineMarkdown(c.trim()));
      const headers = splitRow(trimmed);
      i += 2;
      const rows = [];
      while (i < lines.length && lines[i].trim().startsWith("|")) {
        rows.push(splitRow(lines[i]));
        i += 1;
      }
      const thead = `<thead><tr>${headers.map((h) => `<th>${h}</th>`).join("")}</tr></thead>`;
      const tbody = `<tbody>${rows
        .map((r) => `<tr>${r.map((c) => `<td>${c}</td>`).join("")}</tr>`)
        .join("")}</tbody>`;
      out.push(`<div class="md-table-wrap"><table>${thead}${tbody}</table></div>`);
      continue;
    }

    // 6. 无序列表 - / * / •
    if (/^[-*•]\s+/.test(trimmed)) {
      const items = [];
      while (i < lines.length) {
        const t = lines[i].trim();
        if (/^[-*•]\s+/.test(t)) {
          items.push(`<li>${renderInlineMarkdown(t.replace(/^[-*•]\s+/, ""))}</li>`);
          i += 1;
        } else if (/^\d+[.)]\s+/.test(t) && /^\s{2,}/.test(lines[i]) && items.length) {
          // 嵌套在无序项下的缩进有序子项，直接紧贴渲染
          const prev = items.pop().replace(/<\/li>$/, "");
          items.push(`${prev}<div class="small" style="margin-top:3px;padding-left:6px;">${renderInlineMarkdown(t)}</div></li>`);
          i += 1;
        } else {
          break;
        }
      }
      out.push(`<ul class="md-list">${items.join("")}</ul>`);
      continue;
    }

    // 7. 有序列表 1. / 2.
    if (/^\d+[.)]\s+/.test(trimmed)) {
      const items = [];
      while (i < lines.length && /^\d+[.)]\s+/.test(lines[i].trim())) {
        items.push(`<li>${renderInlineMarkdown(lines[i].trim().replace(/^\d+[.)]\s+/, ""))}</li>`);
        i += 1;
      }
      out.push(`<ol class="md-ol">${items.join("")}</ol>`);
      continue;
    }

    // 8. 普通段落（合并连续非结构行）
    const pLines = [];
    while (i < lines.length) {
      const t = lines[i].trim();
      if (
        !t ||
        t.startsWith("```") ||
        t.startsWith(">") ||
        /^#{1,4}\s+/.test(t) ||
        /^(-{3,}|\*{3,}|_{3,})$/.test(t) ||
        /^[-*•]\s+/.test(t) ||
        /^\d+[.)]\s+/.test(t)
      ) {
        break;
      }
      pLines.push(renderInlineMarkdown(t));
      i += 1;
    }
    if (pLines.length) {
      out.push(`<p class="md-p">${pLines.join("<br />")}</p>`);
    }
  }

  return out.join("");
}

/** 格式化百分比/价格数值，null/NaN 安全回退为 `--`。 */
function fmtReviewNum(v, digits = 2, suffix = "") {
  if (v === null || v === undefined || v === "" || Number.isNaN(Number(v))) return "--";
  return `${Number(v).toFixed(digits)}${suffix}`;
}

/** 格式化涨跌幅并返回对应的 A 股红涨绿跌样式类。 */
function fmtSignedPct(v) {
  if (v === null || v === undefined || v === "" || Number.isNaN(Number(v))) {
    return { text: "--", cls: "muted" };
  }
  const n = Number(v);
  const sign = n > 0 ? "+" : "";
  return { text: `${sign}${n.toFixed(2)}%`, cls: n > 0 ? "up" : n < 0 ? "down" : "muted" };
}

/** 服务端尚无自定义预设时的默认多实例指标组合（双布林带 + EMA20 + 副图 ATR_PCT14） */
const DEFAULT_INSTANCES = [
  {
    instance_id: "boll_20_2",
    template_id: "BOLL",
    params: { length: 20, mult: 2.0 },
    style: { color: "#2962ff" },
    visible: true,
    pane: "main",
  },
  {
    instance_id: "boll_20_1",
    template_id: "BOLL",
    params: { length: 20, mult: 1.0 },
    style: { color: "#f59e0b" },
    visible: true,
    pane: "main",
  },
  {
    instance_id: "ema_20",
    template_id: "EMA",
    params: { length: 20 },
    style: { color: "#ab47bc" },
    visible: true,
    pane: "main",
  },
  {
    instance_id: "atr_pct_14",
    template_id: "ATR_PCT",
    params: { length: 14 },
    style: { color: "#26c6da" },
    visible: true,
    pane: "sub",
  },
];

/** 动态新增指标实例标签（Chip）时循环分配的暗色主题配色表 */
const CHIP_PALETTE = [
  "#2962ff",
  "#f59e0b",
  "#ab47bc",
  "#26c6da",
  "#ec4899",
  "#66bb6a",
  "#ff7043",
];

/**
 * 读取数值输入框内容并转换为有限浮点数；留空或非法字符串统一返回 `null`。
 * @param {string} id 表单输入框 DOM ID
 * @returns {number|null}
 */
function numOrNull(id) {
  const el = document.getElementById(id);
  if (!el) return null;
  const raw = String(el.value || "").trim();
  if (!raw) return null;
  const n = Number(raw);
  return Number.isFinite(n) ? n : null;
}

/**
 * 将多实例指标配置格式化为简短 Chip 标签（如 `BOLL(20,2)`、`MA(5,10,20,60)`、`MACD(12,26,9)`）。
 * @param {object} inst 指标实例配置对象
 * @returns {string}
 */
function fmtInstanceLabel(inst) {
  const p = inst.params || {};
  if (inst.template_id === "BOLL" || inst.template_id === "BBW") {
    return `${inst.template_id}(${p.length ?? 20},${p.mult ?? 2})`;
  }
  if (inst.template_id === "MACD") {
    return `MACD(${p.fast ?? 12},${p.slow ?? 26},${p.signal ?? 9})`;
  }
  if (inst.template_id === "L2_FLOW") {
    return `L2_FLOW(${p.short ?? 5},${p.long ?? 20})`;
  }
  if ((inst.template_id === "MA" || inst.template_id === "EMA") && Array.isArray(p.lengths) && p.lengths.length) {
    return `${inst.template_id}(${p.lengths.join(",")})`;
  }
  if (p.length !== undefined) {
    return `${inst.template_id}(${p.length})`;
  }
  return inst.template_id;
}

const IND_PARAM_PRESETS = {
  MA: { val: "5,10,20,60", ph: "多周期如 5,10,20,60" },
  EMA: { val: "12,26,55", ph: "多周期如 12,26,55" },
  MACD: { val: "12,26,9", ph: "快,慢,信号 如 12,26,9" },
  L2_FLOW: { val: "5,20", ph: "短窗,长窗 如 5,20" },
  BOLL: { val: "20,2.0", ph: "周期,倍数 如 20,2.0" },
  BBW: { val: "20,2.0", ph: "周期,倍数 如 20,2.0" },
  ATR: { val: "14", ph: "周期如 14" },
  ATR_PCT: { val: "14", ph: "周期如 14" },
  HV: { val: "20", ph: "周期如 20" },
};

/** 将实例当前参数序列化为可编辑短字符串（供弹窗修改参数回填）。 */
function paramsToEditText(tpl, params = {}) {
  if (tpl === "MACD") return `${params.fast ?? 12},${params.slow ?? 26},${params.signal ?? 9}`;
  if (tpl === "L2_FLOW") return `${params.short ?? 5},${params.long ?? 20}`;
  if (tpl === "BOLL" || tpl === "BBW") return `${params.length ?? 20},${params.mult ?? 2.0}`;
  if ((tpl === "MA" || tpl === "EMA") && Array.isArray(params.lengths) && params.lengths.length) {
    return params.lengths.join(",");
  }
  return String(params.length ?? 20);
}

/** 按模板解析用户自定义参数串（兼容中英文逗号与空格），返回规范 params 对象或抛错。 */
function parseIndicatorParams(tpl, rawText) {
  const nums = String(rawText || "")
    .replace(/[，、;\s]+/g, ",")
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean)
    .map((s) => Number(s))
    .filter((n) => Number.isFinite(n) && n > 0);
  if (!nums.length) {
    throw new Error(`请输入合法参数（示例：${(IND_PARAM_PRESETS[tpl] || {}).val || "20"}）`);
  }
  if (tpl === "MA" || tpl === "EMA") {
    const lens = Array.from(new Set(nums.map((n) => Math.max(2, Math.round(n))))).slice(0, 10);
    return lens.length > 1 ? { lengths: lens } : { length: lens[0] };
  }
  if (tpl === "MACD") {
    const fast = Math.max(2, Math.round(nums[0] || 12));
    const slow = Math.max(fast + 1, Math.round(nums[1] || 26));
    const signal = Math.max(2, Math.round(nums[2] || 9));
    return { fast, slow, signal };
  }
  if (tpl === "L2_FLOW") {
    const shortWin = Math.max(2, Math.round(nums[0] || 5));
    const longWin = Math.max(shortWin + 1, Math.round(nums[1] || 20));
    return { short: shortWin, long: longWin };
  }
  if (tpl === "BOLL" || tpl === "BBW") {
    const length = Math.max(2, Math.round(nums[0] || 20));
    const mult = Math.max(0.2, Number((nums[1] ?? 2.0).toFixed(2)));
    return { length, mult };
  }
  return { length: Math.max(2, Math.round(nums[0] || 14)) };
}

/**
 * 核心自选看盘工作台视图控制器。
 */
export class TerminalView {
  /**
   * @param {object} [opts={}]
   * @param {Function|null} [opts.onCaseSaved=null] 成功沉淀经典案例后通知外部刷新案例库的回调
   */
  constructor({ onCaseSaved = null } = {}) {
    this.onCaseSaved = onCaseSaved;
    /** 当前选中标的（未拉取自选列表前的兜底展示标的） */
    this.activeSymbol = {
      code: "000001",
      exchange: "SZ",
      full_code: "000001.SZ",
      name: "平安银行",
    };
    this.tf = "1D";
    this.adj = "qfq";
    this.watchlist = [];
    this.activeGroup = "";
    this.presets = [];
    // 深拷贝默认指标实例，避免用户切换显隐或增删实例污染常量模板
    this.instances = structuredClone(DEFAULT_INSTANCES);
    this.lastBars = [];
    this.lastIndicators = null;
    this.editingIndIdx = -1;
    /** 搜索防抖定时器句柄（200ms） */
    this.searchTimer = null;

    const chartMainEl = document.getElementById("terminal-chart-main");
    this.chart = new TerminalChartController(
      chartMainEl,
      document.getElementById("terminal-chart-subpanes"),
      document.getElementById("terminal-ohlc-hud")
    );
    this.drawingLayer = new ChartDrawingLayer(chartMainEl, {
      onToolChange: (tool) => this._syncDrawToolUI(tool),
      onStatusChange: (count) => {
        const badge = document.getElementById("draw-count-badge");
        if (badge) badge.textContent = count > 0 ? `已画 ${count} 条` : "";
      },
    });
    this.chart.drawingLayer = this.drawingLayer;
    this._bindEvents();
    this._renderIndicatorChips();
  }

  /** 绑定移动端分栏切换、股票防抖检索、周期/复权切换、指标预设、右栏检查器及全部表单提交事件。 */
  _bindEvents() {
    // 1. 移动端三栏折叠切换（通过 dataset.mobilePane 配合 CSS 响应式规则显隐对应分栏）
    const mobileTabs = document.getElementById("terminal-mobile-tabs");
    const grid = document.getElementById("terminal-grid");
    if (mobileTabs && grid) {
      mobileTabs.addEventListener("click", (e) => {
        const btn = e.target.closest("button[data-pane]");
        if (!btn) return;
        mobileTabs.querySelectorAll("button").forEach((b) => b.classList.remove("active"));
        btn.classList.add("active");
        grid.dataset.mobilePane = btn.dataset.pane;
      });
    }

    // 2. 股票维表防抖搜索（输入 200ms 后查询；支持直接键入完整代码回车跳转、ESC 或点击空白收起）
    const searchInput = document.getElementById("stock-search-input");
    const searchBox = document.getElementById("stock-search-results");
    if (searchInput && searchBox) {
      searchInput.addEventListener("input", () => {
        clearTimeout(this.searchTimer);
        const q = searchInput.value.trim();
        if (!q) {
          searchBox.classList.add("hidden");
          searchBox.innerHTML = "";
          return;
        }
        this.searchTimer = setTimeout(() => this._runSearch(q), 200);
      });
      searchInput.addEventListener("keydown", (e) => {
        if (e.key === "Enter") {
          e.preventDefault();
          const parsed = parseSymbol(searchInput.value.trim());
          if (parsed) {
            searchBox.classList.add("hidden");
            this.selectSymbol(parsed.code, parsed.exchange);
          }
        } else if (e.key === "Escape") {
          searchBox.classList.add("hidden");
        }
      });
      document.addEventListener("click", (e) => {
        if (!searchBox.contains(e.target) && e.target !== searchInput) {
          searchBox.classList.add("hidden");
        }
      });
    }

    // 3. 预设周期快捷按钮（切换后清空自定义周期框并重拉重采样 K 线）
    const tfPills = document.getElementById("tf-pills");
    if (tfPills) {
      tfPills.addEventListener("click", (e) => {
        const btn = e.target.closest("button[data-tf]");
        if (!btn) return;
        tfPills.querySelectorAll("button").forEach((b) => b.classList.remove("active"));
        btn.classList.add("active");
        const customInput = document.getElementById("custom-tf-input");
        if (customInput) customInput.value = "";
        this.tf = btn.dataset.tf;
        this.loadChart();
      });
    }

    // 4. 全颗粒度自定义周期输入（如 8m、12m、3D、1W、1M，通过正则校验防止非法周期穿透）
    const customTf = document.getElementById("custom-tf-input");
    if (customTf) {
      customTf.addEventListener("keydown", (e) => {
        if (e.key !== "Enter") return;
        e.preventDefault();
        const val = customTf.value.trim();
        if (!/^\d+(m|min|d|D|w|W|M)$/.test(val)) {
          showToast("周期格式示例：8m、12m、3D、1W、1M", true);
          return;
        }
        document.querySelectorAll("#tf-pills button").forEach((b) => b.classList.remove("active"));
        this.tf = val;
        this.loadChart();
      });
    }

    // 5. 复权口径切换（动态前复权 qfq / 后复权 hfq / 不复权 raw）
    const adjPills = document.getElementById("adj-pills");
    if (adjPills) {
      adjPills.addEventListener("click", (e) => {
        const btn = e.target.closest("button[data-adj]");
        if (!btn) return;
        adjPills.querySelectorAll("button").forEach((b) => b.classList.remove("active"));
        btn.classList.add("active");
        this.adj = btn.dataset.adj;
        this.loadChart();
      });
    }

    // 6. 一键全历史缩放、一键定位 L2 历史区间与服务端暗色高清 PNG 导出
    document.getElementById("btn-fit-all")?.addEventListener("click", () => this.chart.fitAll());
    document.getElementById("btn-jump-l2")?.addEventListener("click", () => this._jumpToL2View());
    document.getElementById("btn-export-png")?.addEventListener("click", () => this._exportPng());

    // 7. 图表多实例指标预设切换、保存与增量添加实例
    document.getElementById("preset-select")?.addEventListener("change", (e) => {
      const name = e.target.value;
      const found = this.presets.find((p) => p.name === name);
      if (found && Array.isArray(found.instances) && found.instances.length) {
        this.instances = structuredClone(found.instances);
        this._renderIndicatorChips();
        this._refreshIndicatorsAndRender();
      }
    });

    document.getElementById("btn-save-preset")?.addEventListener("click", () => this._savePreset());
    document.getElementById("btn-add-ind-inst")?.addEventListener("click", () => this._addIndicatorInstance());
    document.getElementById("ind-tpl-select")?.addEventListener("change", (e) => {
      const tpl = e.target.value;
      const inp = document.getElementById("ind-param-input");
      const meta = IND_PARAM_PRESETS[tpl] || { val: "20", ph: "参数" };
      if (inp) {
        inp.value = meta.val;
        inp.placeholder = meta.ph;
      }
    });
    document.getElementById("ind-param-input")?.addEventListener("keydown", (e) => {
      if (e.key === "Enter") {
        e.preventDefault();
        this._addIndicatorInstance();
      }
    });

    // 7b. TradingView 风格画线与尺子工具栏
    const drawPills = document.getElementById("draw-tool-pills");
    if (drawPills) {
      drawPills.addEventListener("click", (e) => {
        const btn = e.target.closest("button[data-draw-tool]");
        if (!btn) return;
        const tool = btn.dataset.drawTool || "pointer";
        this.drawingLayer.setTool(tool);
        if (tool === "ruler") {
          showToast("尺子模式：在图上点起点和终点测涨跌幅/K线数（按 ESC 退出）");
        } else if (tool === "hline") {
          showToast("水平线模式：点击目标价位即画线（自动吸附最近 OHLC）");
        } else if (tool !== "pointer") {
          showToast("画线模式：依次点击起点与终点（画完自动回指针）");
        }
      });
    }
    document.getElementById("draw-color-input")?.addEventListener("input", (e) => {
      this.drawingLayer.setStyle({ color: e.target.value });
    });
    document.getElementById("draw-style-select")?.addEventListener("change", (e) => {
      this.drawingLayer.setStyle({ lineStyle: e.target.value });
    });
    document.getElementById("draw-width-select")?.addEventListener("change", (e) => {
      this.drawingLayer.setStyle({ lineWidth: Number(e.target.value) });
    });
    const magnetBtn = document.getElementById("btn-draw-magnet");
    if (magnetBtn) {
      magnetBtn.addEventListener("click", () => {
        const next = !this.drawingLayer.magnet;
        this.drawingLayer.setStyle({ magnet: next });
        magnetBtn.classList.toggle("active", next);
      });
    }
    document.getElementById("btn-draw-undo")?.addEventListener("click", () => this.drawingLayer.undo());
    document.getElementById("btn-draw-clear")?.addEventListener("click", () => {
      if (!this.drawingLayer.drawings.length && !this.drawingLayer.activeRuler) return;
      this.drawingLayer.clearCurrent();
      showToast("已清空当前标的画线");
    });

    // 7c. 暗色 TradingView 风格指标样式与参数弹窗
    const indModal = document.getElementById("ind-style-modal");
    document.getElementById("ind-modal-close")?.addEventListener("click", () => this._closeIndicatorModal());
    document.getElementById("ind-modal-cancel")?.addEventListener("click", () => this._closeIndicatorModal());
    indModal?.addEventListener("click", (e) => {
      if (e.target === indModal) this._closeIndicatorModal();
    });
    document.addEventListener("keydown", (e) => {
      if (e.key === "Escape" && indModal && !indModal.classList.contains("hidden")) {
        this._closeIndicatorModal();
      }
    });
    document.getElementById("ind-modal-params")?.addEventListener("input", () => {
      const inst = this.instances[this.editingIndIdx];
      if (!inst) return;
      const raw = document.getElementById("ind-modal-params")?.value || "";
      try {
        const previewParams = parseIndicatorParams(inst.template_id, raw);
        this._renderIndModalColors(inst, previewParams);
      } catch {
        // 输入未完成时保持当前颜色项
      }
    });
    document.getElementById("ind-style-form")?.addEventListener("submit", (e) => {
      e.preventDefault();
      this._applyIndicatorModal();
    });

    // 8. 右栏检查器子标签页切换（画像与价位 / AI 复盘 / 存经典案例）
    const inspTabs = document.getElementById("inspector-tabs");
    if (inspTabs) {
      inspTabs.addEventListener("click", (e) => {
        const btn = e.target.closest("button[data-tab]");
        if (!btn) return;
        inspTabs.querySelectorAll("button").forEach((b) => b.classList.remove("active"));
        btn.classList.add("active");
        const tab = btn.dataset.tab;
        document.querySelectorAll("#view-terminal .inspector-body").forEach((p) => p.classList.remove("active"));
        document.getElementById(`inspector-${tab}`)?.classList.add("active");
      });
    }

    // 9. 自选价位表单保存与移除
    document.getElementById("watch-edit-form")?.addEventListener("submit", (e) => {
      e.preventDefault();
      this._saveWatchItem();
    });
    document.getElementById("btn-delete-watch")?.addEventListener("click", () => this._deleteWatchItem());
    document.getElementById("btn-toggle-watch")?.addEventListener("click", () => this._toggleActiveWatch());

    // 10. AI 复盘、显式 Wind 扫雷与报告复制/放大阅读弹窗
    document.getElementById("btn-run-ai-review")?.addEventListener("click", () => this._runAiReview());
    document.getElementById("btn-run-wind-check")?.addEventListener("click", () => this._runWindCheck());
    document.getElementById("ai-review-output")?.addEventListener("click", (e) => {
      const act = e.target.closest("[data-review-action]")?.dataset.reviewAction;
      if (act === "copy") this._copyLastReview();
      if (act === "expand") this._openReviewModal();
    });
    document.getElementById("btn-review-modal-copy")?.addEventListener("click", () => this._copyLastReview());
    document.getElementById("btn-review-modal-close")?.addEventListener("click", () => this._closeReviewModal());
    document.getElementById("review-expand-modal")?.addEventListener("click", (e) => {
      if (e.target.id === "review-expand-modal") this._closeReviewModal();
    });
    document.addEventListener("keydown", (e) => {
      if (e.key === "Escape") this._closeReviewModal();
    });

    // 11. 经典案例结构化沉淀表单
    document.getElementById("save-case-form")?.addEventListener("submit", (e) => {
      e.preventDefault();
      this._saveCase();
    });
  }

  /** 首屏初始化：并发拉取自选股、图表预设与复盘 Skill 列表，并自动选中首个自选标的加载 K 线。 */
  async init() {
    await Promise.allSettled([
      this.loadWatchlist(),
      this.loadPresets(),
      this.loadSkills(),
      this.loadLlmModels(),
    ]);
    if (this.watchlist.length) {
      const first = this.watchlist[0];
      await this.selectSymbol(first.code, first.exchange, first.name);
    } else {
      await this.selectSymbol(this.activeSymbol.code, this.activeSymbol.exchange, this.activeSymbol.name);
    }
  }

  /** 拉取全量自选列表并重绘左侧分组胶囊与标的列表。 */
  async loadWatchlist() {
    try {
      const res = await api.listWatchlist();
      this.watchlist = res.items || [];
      this._renderGroups();
      this._renderWatchList();
      this._updateHeaderWatchBtn();
    } catch (err) {
      const el = document.getElementById("watch-list");
      if (el) el.innerHTML = `<div class="empty-hint">自选加载失败：${escHtml(err.message)}</div>`;
    }
  }

  /** 拉取后端已持久化的图表指标预设并默认激活 `is_default` 预设；失败时静默沿用内置双布林默认组合。 */
  async loadPresets() {
    try {
      const res = await api.listPresets();
      this.presets = res.items || [];
      const sel = document.getElementById("preset-select");
      if (!sel) return;
      sel.innerHTML = "";
      if (!this.presets.length) {
        const opt = document.createElement("option");
        opt.value = "default_dual_boll";
        opt.textContent = "双布林默认预设";
        sel.appendChild(opt);
        return;
      }
      for (const p of this.presets) {
        const opt = document.createElement("option");
        opt.value = p.name;
        opt.textContent = p.is_default ? `★ ${p.name}` : p.name;
        if (p.is_default) opt.selected = true;
        sel.appendChild(opt);
      }
      const def = this.presets.find((p) => p.is_default) || this.presets[0];
      if (def && Array.isArray(def.instances) && def.instances.length) {
        this.instances = structuredClone(def.instances);
        this._renderIndicatorChips();
      }
    } catch {
      // 预设加载失败时保持 DEFAULT_INSTANCES，保证首屏看盘不受阻断
    }
  }

  /** 拉取可用 AI 复盘 Skill 模板列表并填充至右栏下拉选择框。 */
  async loadSkills() {
    const sel = document.getElementById("review-skill-select");
    if (!sel) return;
    try {
      const res = await api.listSkills();
      const skills = res.skills || [];
      sel.innerHTML = "";
      const autoOpt = document.createElement("option");
      autoOpt.value = "";
      autoOpt.textContent = "自动匹配默认 Skill";
      sel.appendChild(autoOpt);
      for (const sk of skills) {
        const opt = document.createElement("option");
        opt.value = sk.name;
        opt.textContent = `${sk.name} — ${sk.description || sk.mode || ""}`;
        sel.appendChild(opt);
      }
    } catch {
      sel.innerHTML = '<option value="">默认复盘 Skill</option>';
    }
  }

  /** 动态拉取后端当前 Key 可用的 LLM 模型列表并填充复盘面板下拉框，记忆上次用户所选模型与思考强度。 */
  async loadLlmModels() {
    const modelSel = document.getElementById("review-model-select");
    const thinkSel = document.getElementById("review-thinking-select");
    if (!modelSel) return;

    const savedModel = localStorage.getItem("bigb_review_model") || "";
    const savedThinking = localStorage.getItem("bigb_review_thinking");

    modelSel.onchange = () => localStorage.setItem("bigb_review_model", modelSel.value);
    if (thinkSel) {
      thinkSel.onchange = () => localStorage.setItem("bigb_review_thinking", thinkSel.value);
    }

    try {
      const res = await api.llmModels("vision");
      const activeCfg = res.active_config?.vision || {};
      const activeModel = activeCfg.model || "";
      const activeThinking = activeCfg.thinking_level || "";
      const rawList = (res.models && (res.models.vision || res.models.chat)) || [];
      // 过滤掉向量 embedding 与纯生图 -image 模型，仅保留适合看图复盘的对话/多模态模型
      const candidates = rawList.filter((m) => {
        const id = String(m.id || "").toLowerCase();
        return id && !id.includes("embedding") && !id.endsWith("-image") && !id.includes("banana");
      });

      modelSel.innerHTML = "";
      const defOpt = document.createElement("option");
      defOpt.value = "";
      defOpt.textContent = activeModel ? `默认 (${activeModel})` : "默认配置模型";
      modelSel.appendChild(defOpt);

      const seen = new Set();
      for (const m of candidates) {
        if (seen.has(m.id)) continue;
        seen.add(m.id);
        const opt = document.createElement("option");
        opt.value = m.id;
        opt.textContent = m.supports_thinking ? `${m.id} · 支持思考` : m.id;
        modelSel.appendChild(opt);
      }
      if (savedModel && seen.has(savedModel)) {
        modelSel.value = savedModel;
      } else if (activeModel && seen.has(activeModel)) {
        modelSel.value = activeModel;
      }
      if (thinkSel) {
        if (savedThinking !== null) {
          thinkSel.value = savedThinking;
        } else if (activeThinking) {
          thinkSel.value = activeThinking;
        }
      }
    } catch {
      if (savedModel) {
        const opt = document.createElement("option");
        opt.value = savedModel;
        opt.textContent = savedModel;
        modelSel.appendChild(opt);
        modelSel.value = savedModel;
      }
      if (thinkSel && savedThinking !== null) {
        thinkSel.value = savedThinking;
      }
    }
  }

  /** 依据当前自选列表动态聚合分组标签栏，并支持点击按组过滤。 */
  _renderGroups() {
    const bar = document.getElementById("watch-group-bar");
    if (!bar) return;
    const groups = Array.from(new Set(this.watchlist.map((w) => w.group_name || "default")));
    bar.innerHTML = `<button class="pill ${this.activeGroup === "" ? "active" : ""}" data-group="">全部(${this.watchlist.length})</button>`;
    for (const g of groups) {
      const cnt = this.watchlist.filter((w) => (w.group_name || "default") === g).length;
      const btn = document.createElement("button");
      btn.className = `pill ${this.activeGroup === g ? "active" : ""}`;
      btn.dataset.group = g;
      btn.textContent = `${g}(${cnt})`;
      bar.appendChild(btn);
    }
    bar.onclick = (e) => {
      const btn = e.target.closest("button[data-group]");
      if (!btn) return;
      this.activeGroup = btn.dataset.group;
      this._renderGroups();
      this._renderWatchList();
    };
  }

  /** 渲染左侧自选列表行（含同花顺来源/软停用徽标与突破/止损价速览），并通过事件委托响应点选。 */
  _renderWatchList() {
    const box = document.getElementById("watch-list");
    if (!box) return;
    const rows = this.activeGroup
      ? this.watchlist.filter((w) => (w.group_name || "default") === this.activeGroup)
      : this.watchlist;
    if (!rows.length) {
      box.innerHTML = '<div class="empty-hint">当前分组暂无自选标的</div>';
      return;
    }
    box.innerHTML = rows
      .map((w) => {
        const isActive = w.code === this.activeSymbol.code && w.exchange === this.activeSymbol.exchange;
        const disabledCls = !w.enabled ? "disabled" : "";
        // 区分手工录入与同花顺云端同步来源；同花顺移除后软停用的标的显式标注“THS已移出”
        const srcBadge =
          w.source === "ths"
            ? `<span class="badge badge-accent">${w.ths_removed ? "THS已移出" : "THS"}</span>`
            : `<span class="badge badge-muted">${escHtml(w.source || "manual")}</span>`;
        const slTxt = w.stop_loss_price ? `止损 ${Number(w.stop_loss_price).toFixed(2)}` : "";
        const boTxt = w.breakout_price ? `突破 ${Number(w.breakout_price).toFixed(2)}` : "";
        return `
          <div class="watch-row ${isActive ? "active" : ""} ${disabledCls}" data-code="${escHtml(w.code)}" data-exchange="${escHtml(w.exchange)}" data-name="${escHtml(w.name || "")}">
            <div class="watch-row-top">
              <strong class="mono">${escHtml(w.full_code || `${w.code}.${w.exchange}`)}</strong>
              <span>${escHtml(w.name || "--")}</span>
              ${srcBadge}
            </div>
            <div class="watch-row-sub mono">
              <span>${escHtml(w.group_name || "default")}</span>
              <span>${escHtml([boTxt, slTxt].filter(Boolean).join(" · ") || w.industry || "")}</span>
            </div>
          </div>`;
      })
      .join("");

    box.onclick = (e) => {
      const row = e.target.closest(".watch-row");
      if (!row) return;
      this.selectSymbol(row.dataset.code, row.dataset.exchange, row.dataset.name);
    };
  }

  /**
   * 调用股票维表模糊搜索接口（代码/名称/拼音缩写），展示候选下拉列表。
   * @param {string} q 用户输入关键词
   */
  async _runSearch(q) {
    const box = document.getElementById("stock-search-results");
    if (!box) return;
    try {
      const res = await api.searchStocks(q, 18);
      const items = res.items || [];
      if (!items.length) {
        box.innerHTML = '<div class="empty-hint">未匹配到股票，可直接输入完整代码回车</div>';
      } else {
        box.innerHTML = items
          .map((s) => {
            const watched = this.watchlist.some((w) => w.code === s.code && w.exchange === s.exchange);
            return `
          <div class="search-item" data-code="${escHtml(s.code)}" data-exchange="${escHtml(s.exchange)}" data-name="${escHtml(s.name || "")}">
            <div>
              <strong class="mono">${escHtml(s.full_code || `${s.code}.${s.exchange}`)}</strong>
              <span>${escHtml(s.name || "")}</span>
            </div>
            <div class="search-item-right">
              <span class="muted small">${escHtml(s.industry || s.area || "")}</span>
              <button type="button" class="btn btn-xs search-watch-btn ${watched ? "is-watched" : ""}" data-action="quick-add-watch">${watched ? "★ 已自选" : "+ 自选"}</button>
            </div>
          </div>`;
          })
          .join("");
      }
      box.classList.remove("hidden");
      box.onclick = async (e) => {
        const quickBtn = e.target.closest('button[data-action="quick-add-watch"]');
        const item = e.target.closest(".search-item");
        if (!item) return;
        if (quickBtn) {
          e.stopPropagation();
          await this._quickToggleWatch(item.dataset.code, item.dataset.exchange, item.dataset.name, quickBtn);
          return;
        }
        box.classList.add("hidden");
        const input = document.getElementById("stock-search-input");
        if (input) input.value = "";
        this.selectSymbol(item.dataset.code, item.dataset.exchange, item.dataset.name);
      };
    } catch {
      box.classList.add("hidden");
    }
  }

  /** 刷新顶部 K 线栏「☆ 加自选 / ★ 已自选」按钮状态。 */
  _updateHeaderWatchBtn() {
    const btn = document.getElementById("btn-toggle-watch");
    if (!btn) return;
    const watched = this.watchlist.some(
      (w) => w.code === this.activeSymbol.code && w.exchange === this.activeSymbol.exchange
    );
    btn.classList.toggle("is-watched", watched);
    btn.textContent = watched ? "★ 已自选" : "☆ 加自选";
    btn.title = watched ? "点击从自选股移除" : "一键加入自选股并同步盯盘";
  }

  /** 顶栏星标按钮：当前标的一键加入或移除自选。 */
  async _toggleActiveWatch() {
    const { code, exchange, name } = this.activeSymbol;
    await this._quickToggleWatch(code, exchange, name, null);
  }

  /**
   * 搜索结果行或顶栏一键加入/移除自选，立刻持久化到 PostgreSQL 并刷新左侧自选列表。
   */
  async _quickToggleWatch(code, exchange, name, btnEl) {
    const normCode = String(code || "").trim();
    const normEx = String(exchange || "").trim().toUpperCase();
    const full = `${normCode}.${normEx}`;
    const existing = this.watchlist.find((w) => w.code === normCode && w.exchange === normEx);
    try {
      if (existing) {
        if (!window.confirm(`确认从自选移除 ${full}（${name || existing.name || normCode}）？`)) return;
        await api.deleteWatch(normEx, normCode);
        if (this.activeSymbol.code === normCode && this.activeSymbol.exchange === normEx) {
          this.chart.setWatchLines(null);
          this._populateWatchForm(null);
        }
        await this.loadWatchlist();
        if (btnEl) {
          btnEl.classList.remove("is-watched");
          btnEl.textContent = "+ 自选";
        }
        showToast(`已从自选移除 ${full}`);
      } else {
        const res = await api.upsertWatch({
          code: normCode,
          exchange: normEx,
          group_name: this.activeGroup || "default",
          enabled: true,
          actor: "web",
        });
        await this.loadWatchlist();
        if (this.activeSymbol.code === normCode && this.activeSymbol.exchange === normEx) {
          this.chart.setWatchLines(res.item);
          this._populateWatchForm(res.item);
        }
        if (btnEl) {
          btnEl.classList.add("is-watched");
          btnEl.textContent = "★ 已自选";
        }
        showToast(`已加入自选 ${full}（${name || normCode}）`);
      }
    } catch (err) {
      showToast(`自选操作失败：${err.message}`, true);
    }
  }

  /**
   * 切换当前活跃标的：更新顶部标题、左侧高亮与右栏自选表单默认值，
   * 随后并发加载该标的 K 线图表与基础画像/历史警报。
   *
   * @param {string} code 6 位证券代码
   * @param {string} exchange 交易所代码（SH/SZ/BJ）
   * @param {string} [nameHint=""] 可选股票名称提示
   */
  async selectSymbol(code, exchange, nameHint = "") {
    const normCode = String(code).trim();
    const normEx = String(exchange).trim().toUpperCase();
    const watch = this.watchlist.find((w) => w.code === normCode && w.exchange === normEx) || null;
    this.activeSymbol = {
      code: normCode,
      exchange: normEx,
      full_code: `${normCode}.${normEx}`,
      name: nameHint || (watch && watch.name) || normCode,
    };

    const codeEl = document.getElementById("active-symbol-code");
    const nameEl = document.getElementById("active-symbol-name");
    if (codeEl) codeEl.textContent = this.activeSymbol.full_code;
    if (nameEl) nameEl.textContent = this.activeSymbol.name;
    this._renderWatchList();
    this._populateWatchForm(watch);
    this._updateHeaderWatchBtn();

    await Promise.allSettled([this.loadChart(), this._loadProfile()]);
  }

  /** 更新主图左上角轻量加载/空数据状态浮标。 */
  _setChartStatus(text, { loading = false, empty = false } = {}) {
    const el = document.getElementById("terminal-chart-status");
    if (!el) return;
    if (!text) {
      el.classList.add("hidden");
      el.classList.remove("is-empty");
      el.innerHTML = "";
      return;
    }
    el.classList.remove("hidden");
    el.classList.toggle("is-empty", Boolean(empty));
    el.innerHTML = `${loading ? '<span class="pulse-dot"></span>' : ""}<span>${escHtml(text)}</span>`;
  }

  /**
   * 按当前 `tf`（周期）与 `adj`（复权方式）拉取最多 240 根 K 线，
   * 具备请求版本号防连点串台、图表 Loading 浮标提示、自动预填经典案例日期与多实例重绘。
   */
  async loadChart() {
    const { code, exchange } = this.activeSymbol;
    const reqTf = this.tf;
    const reqAdj = this.adj;
    const reqSeq = (this._chartReqSeq = (this._chartReqSeq || 0) + 1);
    this._setChartStatus(`正在加载 ${code}.${exchange} · ${reqTf} K 线...`, { loading: true });
    try {
      // 不写死根数上限：传 limit=0 按行情湖/接口实际可用全量历史拉取，拖拽向左即可无断档回看全部历史
      const barRes = await api.getBars(exchange, code, { tf: reqTf, adj: reqAdj, limit: 0 });
      // 若期间用户已切到新标的或新周期，直接丢弃过期响应防画面闪烁串台
      if (reqSeq !== this._chartReqSeq) return;
      this.lastBars = barRes.bars || [];
      const barsMetaEl = document.getElementById("active-bars-meta");
      if (!this.lastBars.length) {
        if (barsMetaEl) barsMetaEl.textContent = `${reqTf} · 0根`;
        this.chart.destroy();
        this._setChartStatus(`暂无 ${code}.${exchange} (${reqTf}) 数据，请检查行情源或切换周期`, { empty: true });
        return;
      }
      const firstBar = this.lastBars[0];
      const lastBar = this.lastBars[this.lastBars.length - 1];
      const fmtDay = (b) => {
        const raw = String(b.time || b.trade_date || "");
        return raw.length === 8 && /^\d+$/.test(raw) ? `${raw.slice(0, 4)}-${raw.slice(4, 6)}-${raw.slice(6, 8)}` : raw.slice(0, 10);
      };
      const l2Days = this.lastBars.reduce((acc, b) => acc + (b.l2_total_large_net_ratio != null ? 1 : 0), 0);
      if (barsMetaEl) {
        const rangeTxt = `${fmtDay(firstBar)}~${fmtDay(lastBar)}`;
        barsMetaEl.textContent = `${this.lastBars.length}根 (${rangeTxt})${l2Days ? ` · L2 ${l2Days}天` : ""}`;
      }
      const startEl = document.getElementById("c-start-date");
      const endEl = document.getElementById("c-end-date");
      const firstTd = this.lastBars[Math.max(0, this.lastBars.length - 30)].trade_date || "";
      const lastTd = lastBar.trade_date || "";
      if (startEl && firstTd) startEl.value = firstTd;
      if (endEl && lastTd) endEl.value = lastTd;
      await this._refreshIndicatorsAndRender();
      if (reqSeq === this._chartReqSeq) this._setChartStatus("");
    } catch (err) {
      if (reqSeq !== this._chartReqSeq) return;
      this._setChartStatus(`加载 ${reqTf} 失败：${err.message}`, { empty: true });
      showToast(`加载 K 线失败：${err.message}`, true);
    }
  }

  /** 一键确保 `L2_FLOW(5,20)` 开启并把视口直接定位到最新有 L2 数据的区间。 */
  async _jumpToL2View() {
    if (/m$/.test(this.tf)) {
      this.tf = "1D";
      document.querySelectorAll("#tf-pills button").forEach((b) => {
        b.classList.toggle("active", b.dataset.tf === "1D");
      });
      await this.loadChart();
    }
    if (!this.lastBars.length) return;
    let lastL2Idx = -1;
    for (let i = this.lastBars.length - 1; i >= 0; i--) {
      if (this.lastBars[i].l2_total_large_net_ratio != null) {
        lastL2Idx = i;
        break;
      }
    }
    if (lastL2Idx < 0) {
      showToast("当前标的已加载区间暂无 L2 日频数据", true);
      return;
    }
    const existing = this.instances.find((x) => x.template_id === "L2_FLOW");
    if (existing) {
      existing.visible = true;
    } else {
      const seq = (this._instSeq = (this._instSeq || 0) + 1);
      this.instances.push({
        instance_id: `l2_flow_${Date.now().toString(36).slice(-5)}_${seq}`,
        template_id: "L2_FLOW",
        params: { short: 5, long: 20 },
        style: { color: "#f59e0b" },
        visible: true,
        pane: "sub",
      });
    }
    this._renderIndicatorChips();
    await this._refreshIndicatorsAndRender();
    const fromIdx = Math.max(0, lastL2Idx - 140);
    const toIdx = Math.min(this.lastBars.length + 5, lastL2Idx + 20);
    this.chart.focusLogicalRange(fromIdx, toIdx);
    showToast("已定位至 L2 净吸筹/派发历史区间");
  }

  /** 将已缓存的 `lastBars` 与当前多实例指标配置发往后端计算，随后统一交由图表控制器重绘。 */
  async _refreshIndicatorsAndRender() {
    if (!this.lastBars.length) {
      this.chart.destroy();
      return;
    }
    let indRes = null;
    if (this.instances.length) {
      try {
        indRes = await api.runIndicators({
          bars: this.lastBars,
          tf: this.tf,
          instances: this.instances,
        });
      } catch (err) {
        showToast(`指标计算失败：${err.message}`, true);
      }
    }
    this.lastIndicators = indRes;
    const watch = this.watchlist.find(
      (w) => w.code === this.activeSymbol.code && w.exchange === this.activeSymbol.exchange
    );
    // 识别分钟级盘中周期（如 5m/8m/15m/60m）以在时间轴显示东八区时分
    const isIntraday = /m$/.test(this.tf);
    this.chart.render(this.lastBars, {
      indicators: indRes,
      watchItem: watch,
      isIntraday,
      drawingKey: `${this.activeSymbol.full_code}::${this.tf}`,
    });
  }

  /** 同步画线工具栏按钮高亮态（如画完自动回退指针或按 ESC 时）。 */
  _syncDrawToolUI(tool) {
    const pills = document.getElementById("draw-tool-pills");
    if (!pills) return;
    pills.querySelectorAll("button[data-draw-tool]").forEach((btn) => {
      btn.classList.toggle("active", btn.dataset.drawTool === tool);
    });
  }

  /** 渲染当前活跃的多实例指标 Chip 标签栏，支持 👁 隐藏/显示、点 ⚙ 调颜色/线型/粗细/参数或点 × 移除。 */
  _renderIndicatorChips() {
    const box = document.getElementById("active-ind-chips");
    if (!box) return;
    box.innerHTML = this.instances
      .map((inst, idx) => {
        const color = (inst.style && inst.style.color) || CHIP_PALETTE[idx % CHIP_PALETTE.length];
        const isHidden = inst.visible === false;
        const offCls = isHidden ? "off" : "";
        const eyeGlyph = isHidden ? "◌" : "👁";
        const eyeTitle = isHidden ? "点击显示该指标" : "点击隐藏该指标";
        return `
          <span class="ind-chip mono ${offCls}" data-idx="${idx}" title="点 👁 或标签显隐 · 点 ⚙ 改颜色/线型/粗细/参数 · 点 × 移除">
            <span class="dot" style="background:${escHtml(color)}"></span>
            <span class="eye" data-eye="${idx}" title="${eyeTitle}">${eyeGlyph}</span>
            <span>${escHtml(fmtInstanceLabel(inst))}</span>
            <span class="edit" data-edit="${idx}" title="设置参数、颜色、虚实线与粗细">⚙</span>
            <span class="rm" data-rm="${idx}" title="移除">×</span>
          </span>`;
      })
      .join("");

    box.onclick = (e) => {
      // 点击 ⚙ 打开 TradingView 风格暗色指标设置弹窗（参数 + 颜色 + 虚实线 + 粗细 + 显隐）
      const editBtn = e.target.closest("[data-edit]");
      if (editBtn) {
        this._openIndicatorModal(Number(editBtn.dataset.edit));
        return;
      }
      // 点击关闭叉号直接删除该实例并重算重绘
      const rm = e.target.closest("[data-rm]");
      if (rm) {
        const idx = Number(rm.dataset.rm);
        this.instances.splice(idx, 1);
        this._renderIndicatorChips();
        this._refreshIndicatorsAndRender();
        return;
      }
      // 点击 👁 或芯片主体切换 visible 开关，保留参数与配色便于临时隐藏对照
      const chip = e.target.closest(".ind-chip");
      if (!chip) return;
      const idx = Number(chip.dataset.idx);
      const inst = this.instances[idx];
      if (!inst) return;
      inst.visible = inst.visible === false;
      this._renderIndicatorChips();
      this._refreshIndicatorsAndRender();
    };
  }

  /** 打开暗色 TradingView 风格指标设置弹窗。 */
  _openIndicatorModal(idx) {
    const inst = this.instances[idx];
    const modal = document.getElementById("ind-style-modal");
    if (!inst || !modal) return;
    this.editingIndIdx = idx;

    const tpl = inst.template_id;
    const meta = IND_PARAM_PRESETS[tpl] || { ph: "参数" };
    const st = inst.style || {};

    const titleEl = document.getElementById("ind-modal-title");
    const labelEl = document.getElementById("ind-modal-param-label");
    const paramsEl = document.getElementById("ind-modal-params");
    const styleEl = document.getElementById("ind-modal-linestyle");
    const widthEl = document.getElementById("ind-modal-linewidth");
    const visEl = document.getElementById("ind-modal-visible");

    if (titleEl) titleEl.textContent = `指标设置 · ${tpl}`;
    if (labelEl) labelEl.textContent = `参数（${meta.ph}）`;
    if (paramsEl) paramsEl.value = paramsToEditText(tpl, inst.params);
    if (styleEl) styleEl.value = st.lineStyle || st.line_style || (tpl === "BOLL" ? "dashed" : "solid");
    if (widthEl) widthEl.value = String(st.lineWidth || st.line_width || 2);
    if (visEl) visEl.checked = inst.visible !== false;

    this._renderIndModalColors(inst, inst.params || {});
    modal.classList.remove("hidden");
  }

  /** 关闭指标设置弹窗。 */
  _closeIndicatorModal() {
    this.editingIndIdx = -1;
    document.getElementById("ind-style-modal")?.classList.add("hidden");
  }

  /** 按当前指标类型与参数动态渲染逐条颜色选择器（支持多周期 MA/EMA、MACD DIF/DEA、BOLL 上中下轨）。 */
  _renderIndModalColors(inst, params) {
    const grid = document.getElementById("ind-modal-colors");
    if (!grid) return;

    // 保留用户在当前弹窗中已调整但尚未提交的颜色值
    const liveColors = {};
    grid.querySelectorAll("input[data-color-key]").forEach((inp) => {
      liveColors[inp.dataset.colorKey] = inp.value;
    });

    const st = inst.style || {};
    const savedColors = st.colors && typeof st.colors === "object" ? st.colors : {};
    const baseColor = liveColors.__base__ || st.color || CHIP_PALETTE[0];
    const tpl = inst.template_id;
    const items = [];

    if ((tpl === "MA" || tpl === "EMA") && Array.isArray(params.lengths) && params.lengths.length > 1) {
      const prefix = tpl.toLowerCase();
      params.lengths.forEach((ln, i) => {
        const key = `${prefix}_${ln}`;
        const val = liveColors[key] || savedColors[key] || CHIP_PALETTE[i % CHIP_PALETTE.length];
        items.push({ key, label: `${tpl}${ln}`, value: val });
      });
    } else if (tpl === "MACD") {
      items.push(
        { key: "dif", label: "DIF 快线", value: liveColors.dif || savedColors.dif || "#f59e0b" },
        { key: "dea", label: "DEA 慢线", value: liveColors.dea || savedColors.dea || "#38bdf8" }
      );
    } else if (tpl === "L2_FLOW") {
      items.push(
        { key: "cum_short", label: `${params.short ?? 5}日累计线`, value: liveColors.cum_short || savedColors.cum_short || "#f59e0b" },
        { key: "cum_long", label: `${params.long ?? 20}日拥挤线`, value: liveColors.cum_long || savedColors.cum_long || "#38bdf8" }
      );
    } else if (tpl === "BOLL") {
      items.push(
        { key: "upper", label: "上轨", value: liveColors.upper || savedColors.upper || baseColor },
        { key: "mid", label: "中轨", value: liveColors.mid || savedColors.mid || baseColor },
        { key: "lower", label: "下轨", value: liveColors.lower || savedColors.lower || baseColor }
      );
    } else {
      const lenTag = params.length !== undefined ? `${tpl}(${params.length})` : tpl;
      items.push({ key: "__base__", label: lenTag, value: baseColor });
    }

    grid.innerHTML = items
      .map(
        (it) => `
        <label class="color-swatch-item mono">
          <span>${escHtml(it.label)}</span>
          <input type="color" class="color-picker-xs" data-color-key="${escHtml(it.key)}" value="${escHtml(it.value)}" />
        </label>`
      )
      .join("");
  }

  /** 应用弹窗内的参数、颜色、虚实线型、粗细与显隐状态并立即重绘主副图。 */
  _applyIndicatorModal() {
    const inst = this.instances[this.editingIndIdx];
    if (!inst) {
      this._closeIndicatorModal();
      return;
    }
    const rawParams = document.getElementById("ind-modal-params")?.value || "";
    let nextParams;
    try {
      nextParams = parseIndicatorParams(inst.template_id, rawParams);
    } catch (err) {
      showToast(err.message, true);
      return;
    }

    const lineStyle = document.getElementById("ind-modal-linestyle")?.value || "solid";
    const lineWidth = Math.max(1, Math.min(4, Number(document.getElementById("ind-modal-linewidth")?.value || 2)));
    const visible = Boolean(document.getElementById("ind-modal-visible")?.checked);

    const grid = document.getElementById("ind-modal-colors");
    const nextColors = {};
    let baseColor = (inst.style && inst.style.color) || CHIP_PALETTE[0];
    grid?.querySelectorAll("input[data-color-key]").forEach((inp) => {
      const key = inp.dataset.colorKey;
      if (key === "__base__") {
        baseColor = inp.value;
      } else if (key) {
        nextColors[key] = inp.value;
      }
    });

    const hasPerLineColors = Object.keys(nextColors).length > 0;
    if (hasPerLineColors) {
      baseColor = nextColors.mid || nextColors.dif || Object.values(nextColors)[0] || baseColor;
    }

    const nextStyle = { ...(inst.style || {}), color: baseColor, lineStyle, lineWidth };
    if (hasPerLineColors) {
      nextStyle.colors = nextColors;
    } else {
      delete nextStyle.colors;
    }

    inst.params = nextParams;
    inst.visible = visible;
    inst.style = nextStyle;

    this._closeIndicatorModal();
    this._renderIndicatorChips();
    this._refreshIndicatorsAndRender();
    showToast(`已更新 ${fmtInstanceLabel(inst)} 样式`);
  }

  /** 按工具栏所选模板与自定义参数新增指标实例（MA/EMA 支持逗号分隔多条参数如 5,10,20,60，MACD 支持 快,慢,信号）。 */
  _addIndicatorInstance() {
    const tpl = document.getElementById("ind-tpl-select")?.value || "MA";
    const rawParam = document.getElementById("ind-param-input")?.value || (IND_PARAM_PRESETS[tpl] || {}).val || "20";
    let params;
    try {
      params = parseIndicatorParams(tpl, rawParam);
    } catch (err) {
      showToast(err.message, true);
      return;
    }
    const color = CHIP_PALETTE[this.instances.length % CHIP_PALETTE.length];
    const pane = ["BOLL", "MA", "EMA"].includes(tpl) ? "main" : "sub";
    const seq = (this._instSeq = (this._instSeq || 0) + 1);
    const id = `${tpl.toLowerCase()}_${Date.now().toString(36).slice(-5)}_${seq}`;
    this.instances.push({
      instance_id: id,
      template_id: tpl,
      params,
      style: { color },
      visible: true,
      pane,
    });
    this._renderIndicatorChips();
    this._refreshIndicatorsAndRender();
  }

  /** 将当前多实例指标组合保存为服务端预设并设为默认，供跨设备复用及 PNG 出图调用。 */
  async _savePreset() {
    const name = window.prompt("保存当前多实例指标组合为预设名称：", "dual_boll_pro");
    if (!name || !name.trim()) return;
    try {
      await api.upsertPreset({
        name: name.trim(),
        timeframe: this.tf,
        is_default: true,
        instances: this.instances,
      });
      showToast(`已保存预设：${name.trim()}`);
      await this.loadPresets();
    } catch (err) {
      showToast(`保存预设失败：${err.message}`, true);
    }
  }

  /** 调用后端暗色 PNG 渲染接口并通过临时 Blob URL 触发浏览器本地下载。 */
  async _exportPng() {
    try {
      const resp = await api.downloadChartPng(this.activeSymbol.exchange, this.activeSymbol.code, {
        tf: this.tf,
        adj: this.adj,
        limit: 120,
      });
      const blob = await resp.blob();
      const url = URL.createObjectURL(blob);
      const a = document.createElement("a");
      a.href = url;
      a.download = `${this.activeSymbol.full_code}_${this.tf}.png`;
      a.click();
      // 延迟 1 秒回收 Blob 对象引用，避免部分浏览器尚未启动下载即释放流
      setTimeout(() => URL.revokeObjectURL(url), 1000);
      showToast("高清暗色 PNG 已生成");
    } catch (err) {
      showToast(`导出 PNG 失败：${err.message}`, true);
    }
  }

  /**
   * 使用当前标的自选配置回填右栏风控价位与备注表单（非自选标的回退默认参数）。
   * @param {object|null} watch 自选记录对象
   */
  _populateWatchForm(watch) {
    const setVal = (id, v) => {
      const el = document.getElementById(id);
      if (el) el.value = v ?? "";
    };
    setVal("w-group", watch ? watch.group_name : "default");
    const en = document.getElementById("w-enabled");
    if (en) en.checked = watch ? Boolean(watch.enabled) : true;
    setVal("w-buy-low", watch?.buy_zone_low ?? "");
    setVal("w-buy-high", watch?.buy_zone_high ?? "");
    setVal("w-breakout", watch?.breakout_price ?? "");
    setVal("w-stoploss", watch?.stop_loss_price ?? "");
    setVal("w-open-min", watch?.open_min_pct ?? -4.0);
    setVal("w-open-max", watch?.open_max_pct ?? 6.0);
    setVal("w-note", watch?.user_note ?? "");
  }

  /** 加载标的 `stocks_dim` 维度画像（申万行业、地域、上市日期）、自选最新价位线及最近 10 条历史警报。 */
  async _loadProfile() {
    const card = document.getElementById("stock-profile-card");
    const metaBadge = document.getElementById("active-symbol-meta");
    const alertList = document.getElementById("symbol-alert-list");
    try {
      const prof = await api.stockProfile(this.activeSymbol.exchange, this.activeSymbol.code);
      const s = prof.stock || {};
      this.activeSymbol.name = s.name || this.activeSymbol.name;
      const nameEl = document.getElementById("active-symbol-name");
      if (nameEl) nameEl.textContent = this.activeSymbol.name;
      if (metaBadge) metaBadge.textContent = [s.industry, s.area, s.board].filter(Boolean).join(" · ") || "--";
      if (card) {
        const areaStr = [s.province, s.city, s.area].filter(Boolean).join(" ") || "--";
        const boardBadge = s.board ? `<span class="badge badge-muted mono">${escHtml(s.board)}</span>` : "";
        card.innerHTML = `
          <div class="profile-head">
            <div class="profile-title-group">
              <span class="profile-name">${escHtml(s.name || "")}</span>
              <span class="profile-code mono">${escHtml(s.full_code || this.activeSymbol.full_code)}</span>
            </div>
            ${boardBadge}
          </div>
          <div class="profile-meta-lines">
            <div>行业 <span>${escHtml(s.industry || "--")}</span> · 申万 <span class="mono">${escHtml(s.sw_industry_l1 || "--")}</span></div>
            <div>地域 <span>${escHtml(areaStr)}</span> · 上市 <span class="mono">${escHtml(s.list_date || "--")}</span></div>
          </div>`;
      }
      if (prof.watch_item) {
        this._populateWatchForm(prof.watch_item);
        this.chart.setWatchLines(prof.watch_item);
      }
      if (alertList) {
        const alerts = prof.recent_alerts || [];
        alertList.innerHTML = alerts.length
          ? alerts
              .slice(0, 10)
              .map(
                (a) => `
              <div class="mini-card">
                <div class="row-between">
                  <strong>${escHtml(a.title || a.alert_type)}</strong>
                  <span class="mono muted">${escHtml(a.trade_date || "")}</span>
                </div>
                <div class="muted">${escHtml(a.body || "")}</div>
              </div>`
              )
              .join("")
          : '<div class="empty-hint">暂无历史触发警报</div>';
      }
    } catch {
      if (card) card.textContent = `${this.activeSymbol.full_code}（未命中 stocks_dim 维度表）`;
      if (metaBadge) metaBadge.textContent = "--";
    }
  }

  /** 提交保存当前标的自选参数与买卖/止损价位线，后端同步落盘 PostgreSQL 与 `manual_watch.json`。 */
  async _saveWatchItem() {
    const payload = {
      code: this.activeSymbol.code,
      exchange: this.activeSymbol.exchange,
      group_name: document.getElementById("w-group")?.value.trim() || "default",
      enabled: Boolean(document.getElementById("w-enabled")?.checked),
      buy_zone_low: numOrNull("w-buy-low"),
      buy_zone_high: numOrNull("w-buy-high"),
      breakout_price: numOrNull("w-breakout"),
      stop_loss_price: numOrNull("w-stoploss"),
      open_min_pct: numOrNull("w-open-min") ?? -4.0,
      open_max_pct: numOrNull("w-open-max") ?? 6.0,
      user_note: document.getElementById("w-note")?.value || "",
      actor: "web",
    };
    try {
      const res = await api.upsertWatch(payload);
      // 立即在主图上刷新水平价位线，提供零延迟视觉反馈
      this.chart.setWatchLines(res.item);
      await this.loadWatchlist();
      showToast(`已保存 ${this.activeSymbol.full_code} 并同步 manual_watch.json`);
    } catch (err) {
      showToast(`保存失败：${err.message}`, true);
    }
  }

  /** 经二次确认后从自选股移除当前标的，并清除主图价位线与表单值。 */
  async _deleteWatchItem() {
    if (!window.confirm(`确认从自选移除 ${this.activeSymbol.full_code}？`)) return;
    try {
      await api.deleteWatch(this.activeSymbol.exchange, this.activeSymbol.code);
      this.chart.setWatchLines(null);
      this._populateWatchForm(null);
      await this.loadWatchlist();
      showToast(`已移除 ${this.activeSymbol.full_code}`);
    } catch (err) {
      showToast(`移除失败：${err.message}`, true);
    }
  }

  /** 构建 Wind 只读排雷卡片 HTML（用于独立扫雷或随 AI 复盘联动展示）。 */
  _buildWindCardHtml(windData, { showActions = false } = {}) {
    if (!windData) return "";
    const actionsHtml = showActions
      ? `<div class="review-card-actions">
          <button type="button" class="btn-ghost-xs" data-review-action="copy">复制</button>
          <button type="button" class="btn-ghost-xs" data-review-action="expand">放大</button>
        </div>`
      : "";
    const tools = (windData.tools_used || []).filter(Boolean);
    const toolsBadge = tools.length ? `<span class="badge badge-muted mono">${escHtml(tools.join(", "))}</span>` : "";

    if (!windData.ok) {
      return `
        <section class="review-card review-card-wind">
          <div class="review-card-head">
            <div class="review-card-head-left">
              <span class="badge badge-muted">WIND 只读</span>
              <span class="review-card-title">公告/风险扫雷未就绪</span>
            </div>
            ${actionsHtml}
          </div>
          <div class="wind-item-list">
            <div class="wind-item-row">
              <div class="wind-item-title muted">${escHtml(windData.error || "Wind MCP 尚未配置或启用")}</div>
            </div>
          </div>
        </section>`;
    }

    const catLabelMap = {
      recentevent: "深度综述",
      announcement: "官方公告",
      announcements: "官方公告",
      recentannouncements: "官方公告",
      news: "动态/新闻",
      events: "重大事件",
      research: "研报观点",
      researchreports: "研报观点",
      opinions: "研报观点",
      qa: "互动易",
      investorqa: "互动易",
      interactions: "互动易",
      risk_check: "风险排雷",
    };
    const rawItems = Array.isArray(windData.items) ? windData.items : [];
    // 深度综述（recentEvent）置顶展示，其余按公告日倒序排列，保留原始 [W#] 溯源编号与 AI 复盘严格对齐
    const items = rawItems.slice().sort((a, b) => {
      const aTop = String(a.category || "").toLowerCase() === "recentevent" ? 1 : 0;
      const bTop = String(b.category || "").toLowerCase() === "recentevent" ? 1 : 0;
      if (aTop !== bTop) return bTop - aTop;
      return String(b.ann_date || "").localeCompare(String(a.ann_date || ""));
    });
    const listHtml = items.length
      ? items
          .map((it) => {
            const rf = it.raw_fields && typeof it.raw_fields === "object" ? it.raw_fields : {};
            const rawCat = String(it.category || "公告");
            const catKey = rawCat.toLowerCase();
            const catLabel = catLabelMap[catKey] || rawCat;
            const rawAbs = String(rf.abstract || rf.summary || rf.snippet || "").trim();
            const absText = rawAbs && rawAbs !== String(it.title || "").trim() ? rawAbs : "";
            const rawMd = String(rf.content || "").trim();
            const hasRichMd = rawMd.length > 40 && (rawMd.split("\n")[0] || "").split("_").length < 8;
            const rawUrl = String(rf.url || rf.link || rf.pdf_url || "").trim();
            const safeUrl = /^https?:\/\//i.test(rawUrl) ? rawUrl : "";
            const linkHtml = safeUrl
              ? `<a class="wind-item-link" href="${escHtml(safeUrl)}" target="_blank" rel="noopener noreferrer">查看原文 ↗</a>`
              : "";
            const dateBadge = it.ann_date
              ? `<span class="badge badge-muted mono">${escHtml(it.ann_date)}</span>`
              : catKey === "recentevent"
                ? `<span class="badge badge-muted">实时汇总</span>`
                : "";
            const absHtml = absText ? `<div class="wind-item-abstract">${escHtml(absText)}</div>` : "";
            const mdHtml = hasRichMd
              ? `<details class="wind-md-details" open>
                   <summary>深度事件与资金/风险拆解（点此折叠/展开）</summary>
                   <div class="md-body wind-md-body">${renderSafeMarkdown(rawMd)}</div>
                 </details>`
              : "";
            return `
          <div class="wind-item-row ${catKey === "recentevent" ? "wind-item-featured" : ""}">
            <div class="wind-item-meta">
              <span class="wind-cite-pill mono">${escHtml(it.citation || "[W]")}</span>
              ${dateBadge}
              <span class="badge badge-accent">${escHtml(catLabel)}</span>
              ${linkHtml}
            </div>
            <div class="wind-item-title">${escHtml(it.title || "")}</div>
            ${absHtml}
            ${mdHtml}
          </div>`;
          })
          .join("")
      : `<div class="wind-item-row"><div class="wind-item-title muted">近 90 日未返回新增风险/公告条目。</div></div>`;

    return `
      <section class="review-card review-card-wind">
        <div class="review-card-head">
          <div class="review-card-head-left">
            <span class="wind-cite-pill">WIND 只读</span>
            <span class="review-card-title">公告/风险扫雷 (${items.length})</span>
            ${toolsBadge}
          </div>
          ${actionsHtml}
        </div>
        <div class="wind-item-list">${listHtml}</div>
      </section>`;
  }

  /** 将最近一次复盘或 Wind 扫雷纯文本复制到剪贴板。 */
  async _copyLastReview() {
    if (!this.lastReviewRawText) {
      showToast("暂无可复制内容", true);
      return;
    }
    try {
      await navigator.clipboard.writeText(this.lastReviewRawText);
      showToast("已复制复盘原文到剪贴板");
    } catch {
      const ta = document.createElement("textarea");
      ta.value = this.lastReviewRawText;
      document.body.appendChild(ta);
      ta.select();
      document.execCommand("copy");
      ta.remove();
      showToast("已复制复盘原文");
    }
  }

  /** 打开大屏居中阅读弹窗，方便舒适阅读长篇 AI 深度复盘报告。 */
  _openReviewModal() {
    if (!this.lastReviewHtml) return;
    const modal = document.getElementById("review-expand-modal");
    const titleEl = document.getElementById("review-modal-title");
    const subEl = document.getElementById("review-modal-sub");
    const bodyEl = document.getElementById("review-modal-body");
    if (!modal || !bodyEl) return;
    if (titleEl) titleEl.textContent = this.lastReviewTitle || "AI 复盘报告";
    if (subEl) subEl.textContent = this.lastReviewSub || "";
    bodyEl.innerHTML = this.lastReviewHtml;
    modal.classList.remove("hidden");
  }

  /** 关闭放大阅读弹窗。 */
  _closeReviewModal() {
    document.getElementById("review-expand-modal")?.classList.add("hidden");
  }

  /**
   * 触发当前标的的两段隔离 AI 复盘：
   *   - 第 1 段固定以暗色终端 KPI 数据卡展示后端直出的 0% AI 客观原值事实；
   *   - 第 2 段独立以安全 Markdown 排版卡片展示 LLM 基于暗色附图与 Skill 生成的复盘与纪律提示。
   */
  async _runAiReview() {
    const out = document.getElementById("ai-review-output");
    if (!out) return;
    const btnReview = document.getElementById("btn-run-ai-review");
    const btnWind = document.getElementById("btn-run-wind-check");
    if (btnReview) btnReview.disabled = true;
    if (btnWind) btnWind.disabled = true;

    out.innerHTML = `
      <div class="review-loading-card">
        <span class="pulse-dot"></span>
        <div class="review-empty-title">正在生成客观原值、暗色图表与 AI 复盘...</div>
        <div class="muted small mono">${escHtml(this.activeSymbol.full_code)} · ${escHtml(this.tf)}</div>
      </div>`;

    const skillName = document.getElementById("review-skill-select")?.value || null;
    const userPrompt = document.getElementById("review-prompt-input")?.value.trim() || "";
    const selectedModel = document.getElementById("review-model-select")?.value || "";
    const selectedThinking = document.getElementById("review-thinking-select")?.value ?? "";
    try {
      const reqPayload = {
        tf: this.tf,
        adj: this.adj,
        skill_name: skillName,
        user_prompt: userPrompt,
      };
      if (selectedModel) reqPayload.model = selectedModel;
      if (selectedThinking !== "") reqPayload.thinking_level = selectedThinking;
      const res = await api.aiReview(this.activeSymbol.exchange, this.activeSymbol.code, reqPayload);
      const b = res.raw_facts?.latest_bar || {};
      const pa = res.raw_facts?.pa_latest || {};
      const llmInfo = res.llm || {};
      const tfLabel = res.raw_facts?.timeframe || this.tf;
      const pct = fmtSignedPct(b.pct_chg);
      const modelLabel = llmInfo.model
        ? `${llmInfo.model}${llmInfo.thinking_level ? ` · ${llmInfo.thinking_level}` : ""}`
        : "未调用 LLM";
      const kbSize = res.chart_png_bytes ? `${(res.chart_png_bytes / 1024).toFixed(1)} KB` : "0 KB";
      const paState = pa.pullback_state || "NONE";

      const factsCardHtml = `
        <section class="review-card review-card-facts">
          <div class="review-card-head">
            <div class="review-card-head-left">
              <span class="badge badge-accent">0% AI 原值</span>
              <span class="review-card-title mono">${escHtml(res.full_code || this.activeSymbol.full_code)} · ${escHtml(tfLabel)}</span>
            </div>
            <div class="review-card-actions">
              <button type="button" class="btn-ghost-xs" data-review-action="copy" title="复制复盘全文">复制</button>
              <button type="button" class="btn-ghost-xs" data-review-action="expand" title="大屏舒适阅读">放大</button>
            </div>
          </div>
          <div class="review-kpi-grid">
            <div class="review-kpi-cell">
              <span class="review-kpi-label">收盘 / 涨跌</span>
              <span class="review-kpi-val mono">
                ${escHtml(fmtReviewNum(b.close, 2))}
                <span class="${pct.cls}" style="margin-left:4px;">${escHtml(pct.text)}</span>
              </span>
            </div>
            <div class="review-kpi-cell">
              <span class="review-kpi-label">振幅 (AMP)</span>
              <span class="review-kpi-val mono">${escHtml(fmtReviewNum(b.amplitude_pct, 2, "%"))}</span>
            </div>
            <div class="review-kpi-cell">
              <span class="review-kpi-label">换手 (TR)</span>
              <span class="review-kpi-val mono">${escHtml(fmtReviewNum(b.turnover_rate, 2, "%"))}</span>
            </div>
            <div class="review-kpi-cell">
              <span class="review-kpi-label">自由换手 (TRF)</span>
              <span class="review-kpi-val mono">${escHtml(fmtReviewNum(b.turnover_rate_f, 2, "%"))}</span>
            </div>
          </div>
          <div class="review-tag-row">
            <span class="review-tag ${paState !== "NONE" ? "tag-active" : ""}">PA: <span class="mono">${escHtml(paState)}</span></span>
            <span class="review-tag ${pa.is_barbwire ? "tag-warn" : ""}">铁丝网: ${pa.is_barbwire ? "是" : "否"}</span>
            <span class="review-tag ${pa.is_climax_bar ? "tag-up" : ""}">高潮K: ${pa.is_climax_bar ? "是" : "否"}</span>
            <span class="review-tag">Skill: ${escHtml(res.skill?.name || "--")}</span>
            <span class="review-tag mono">图 ${escHtml(kbSize)}</span>
          </div>
        </section>`;

      const windCardHtml = res.raw_facts?.wind_intel ? this._buildWindCardHtml(res.raw_facts.wind_intel) : "";

      const aiCardHtml = `
        <section class="review-card review-card-ai">
          <div class="review-card-head">
            <div class="review-card-head-left">
              <span class="badge badge-accent">AI 解读</span>
              <span class="review-card-title">复盘与纪律提示</span>
            </div>
            <span class="badge badge-muted mono">${escHtml(modelLabel)}</span>
          </div>
          <div class="md-body">${renderSafeMarkdown(res.ai_commentary || "(无 AI 输出)")}</div>
        </section>`;

      const fullHtml = factsCardHtml + windCardHtml + aiCardHtml;
      const windCited = res.raw_facts?.wind_intel?.cited_summary_lines || [];
      this.lastReviewTitle = `${this.activeSymbol.name || ""} AI 复盘报告`.trim();
      this.lastReviewSub = `${res.full_code || this.activeSymbol.full_code} · ${tfLabel} · ${modelLabel}`;
      this.lastReviewHtml = fullHtml;
      this.lastReviewRawText = [
        `【1. 客观原值事实 · 0% AI】 ${res.full_code} (${tfLabel})`,
        `收盘: ${fmtReviewNum(b.close, 2)} (${pct.text}) | AMP: ${fmtReviewNum(b.amplitude_pct, 2, "%")}`,
        `TR: ${fmtReviewNum(b.turnover_rate, 2, "%")} | TRF: ${fmtReviewNum(b.turnover_rate_f, 2, "%")}`,
        `PA: ${paState} | 铁丝网: ${pa.is_barbwire ? "是" : "否"} | 高潮K: ${pa.is_climax_bar ? "是" : "否"} | Skill: ${res.skill?.name || "--"}`,
        ...(windCited.length ? ["", "【Wind 只读排雷证据】", ...windCited] : []),
        "",
        `【2. AI 复盘与纪律提示 · ${modelLabel}】`,
        res.ai_commentary || "(无 AI 输出)",
      ].join("\n");

      out.innerHTML = fullHtml;
      out.scrollTop = 0;
    } catch (err) {
      out.innerHTML = `<div class="review-error-card"><strong>复盘请求失败</strong><div>${escHtml(err.message)}</div></div>`;
    } finally {
      if (btnReview) btnReview.disabled = false;
      if (btnWind) btnWind.disabled = false;
    }
  }

  /** 仅在用户显式点击“Wind 扫雷”时调用外部只读情报层，查询公告/研报风险且严禁回写行情湖。 */
  async _runWindCheck() {
    const out = document.getElementById("ai-review-output");
    if (!out) return;
    const btnReview = document.getElementById("btn-run-ai-review");
    const btnWind = document.getElementById("btn-run-wind-check");
    if (btnReview) btnReview.disabled = true;
    if (btnWind) btnWind.disabled = true;

    out.innerHTML = `
      <div class="review-loading-card">
        <span class="pulse-dot"></span>
        <div class="review-empty-title">正在查询 Wind 只读公告与风险扫雷...</div>
        <div class="muted small mono">${escHtml(this.activeSymbol.full_code)}</div>
      </div>`;

    try {
      const res = await api.windCheck({ symbol: this.activeSymbol.full_code, topic: "risk_check" });
      const html = this._buildWindCardHtml(res, { showActions: true });
      const rawItems = Array.isArray(res.items) ? res.items : [];
      const sortedItems = rawItems.slice().sort((a, b) => {
        const aTop = String(a.category || "").toLowerCase() === "recentevent" ? 1 : 0;
        const bTop = String(b.category || "").toLowerCase() === "recentevent" ? 1 : 0;
        if (aTop !== bTop) return bTop - aTop;
        return String(b.ann_date || "").localeCompare(String(a.ann_date || ""));
      });
      const copyLines = sortedItems.map((it) => {
        const rf = it.raw_fields && typeof it.raw_fields === "object" ? it.raw_fields : {};
        const head = `${it.citation || "[W]"} (${it.ann_date || "实时汇总"}) [${it.category || "公告"}] ${it.title || ""}`;
        const abs = String(rf.abstract || rf.summary || "").trim();
        const md = String(rf.content || "").trim();
        const url = /^https?:\/\//i.test(String(rf.url || "").trim()) ? String(rf.url).trim() : "";
        return [
          head,
          abs && abs !== it.title ? `  摘要：${abs}` : "",
          md ? `\n${md}` : "",
          url ? `  原文：${url}` : "",
        ]
          .filter(Boolean)
          .join("\n");
      });
      this.lastReviewTitle = `${this.activeSymbol.name || ""} Wind 只读排雷`.trim();
      this.lastReviewSub = this.activeSymbol.full_code;
      this.lastReviewHtml = html;
      this.lastReviewRawText = res.ok
        ? `【Wind 情报扫雷】 ${this.activeSymbol.full_code}\n` +
          (copyLines.length ? copyLines.join("\n\n") : "近 90 日未返回新增风险/公告条目。")
        : `【Wind 情报扫雷 · 未就绪/失败】 ${this.activeSymbol.full_code}\n${res.error || "未知错误"}`;
      out.innerHTML = html;
      out.scrollTop = 0;
    } catch (err) {
      out.innerHTML = `<div class="review-error-card"><strong>Wind 扫雷失败</strong><div>${escHtml(err.message)}</div></div>`;
    } finally {
      if (btnReview) btnReview.disabled = false;
      if (btnWind) btnWind.disabled = false;
    }
  }

  /** 将当前标的走势切片（附带已加载 K 线与后端同步生成的暗色截图）结构化沉淀为经典案例样本。 */
  async _saveCase() {
    const tagsRaw = document.getElementById("c-tags")?.value || "";
    // 同时兼容英文逗号与中文全角逗号分隔多标签
    const tags = tagsRaw
      .split(/[,，]/)
      .map((t) => t.trim())
      .filter(Boolean);
    const payload = {
      code: this.activeSymbol.code,
      exchange: this.activeSymbol.exchange,
      title: document.getElementById("c-title")?.value.trim() || "",
      timeframe: this.tf,
      start_date: document.getElementById("c-start-date")?.value.trim() || "",
      end_date: document.getElementById("c-end-date")?.value.trim() || "",
      outcome_tag: document.getElementById("c-outcome")?.value || "win",
      tags,
      structured_content: {
        market_context: document.getElementById("c-context")?.value.trim() || "",
        setup_summary: document.getElementById("c-setup")?.value.trim() || "",
        entry_logic: document.getElementById("c-entry")?.value.trim() || "",
        risk_control: document.getElementById("c-risk")?.value.trim() || "",
        lesson: document.getElementById("c-lesson")?.value.trim() || "",
      },
      bars: this.lastBars.length ? this.lastBars : null,
      render_chart: true,
    };
    try {
      const res = await api.createCase(payload);
      showToast(`经典案例已入库 (#${res.case?.id})`);
      document.getElementById("save-case-form")?.reset();
      if (this.onCaseSaved) this.onCaseSaved();
    } catch (err) {
      showToast(`案例入库失败：${err.message}`, true);
    }
  }
}
