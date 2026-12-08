/**
 * @fileoverview 经典案例库浏览、客观特征相似度匹配与双 K 线对比视图模块。
 *
 * 模块定位：
 *   - 对应暗色 Web 终端的「经典案例」视图（`#view-cases`）。
 *   - 支持按标签与盈亏结果筛选已沉淀的历史案例，以及输入当前标的执行 0% AI 纯客观数值特征向量相似度匹配。
 *   - 选中案例后并排渲染两个独立的 Lightweight Charts 实例：左图为目标标的当前行情，
 *     右图为历史案例按 `asOfDate = case.end_date` 严格时点截断（因果动态前复权）的历史 K 线，
 *     并在下方呈现客观指标差异表与价格行为（PA）回撤状态对比。
 *
 * 依赖的 API / DOM 契约：
 *   - API：`api.listCases`、`api.matchSimilarCases`、`api.compareCase`、`api.getBars`。
 *   - DOM：`#cases-list`、`#case-filter-tag`、`#case-filter-outcome`、`#case-match-symbol`、
 *     `#case-compare-symbol`、`#case-detail-title`、`#cmp-cur-label`、`#cmp-case-label`、
 *     `#cmp-chart-current`、`#cmp-chart-case`、`#case-diff-table-wrap` 及对应操作按钮。
 */
import { api, escHtml, parseSymbol, showToast } from "./api.js?v=20261208c";
import { TerminalChartController } from "./chart.js?v=20261208c";

/**
 * 格式化对比表中的数值字段，缺失或非数字值统一回退为 `"N/A"`。
 * @param {any} val 原始数值
 * @param {string} [unit=""] 可选单位后缀（如 `%`）
 * @returns {string} 保留两位小数的格式化文本
 */
function fmtVal(val, unit = "") {
  if (val === null || val === undefined || Number.isNaN(Number(val))) return "N/A";
  return `${Number(val).toFixed(2)}${unit}`;
}

/**
 * 经典案例库与双图对照视图控制器。
 */
export class CasesView {
  /** 初始化案例状态列表以及左右两幅独立 K 线控制器，并绑定交互按钮。 */
  constructor() {
    this.cases = [];
    this.selectedCase = null;
    // 左图渲染待对比当前标的，右图渲染历史经典案例（两图均无需副图和顶部 HUD）
    this.curChart = new TerminalChartController(document.getElementById("cmp-chart-current"), null, null);
    this.caseChart = new TerminalChartController(document.getElementById("cmp-chart-case"), null, null);
    this._bindEvents();
  }

  /** 绑定刷新列表、按标的匹配相似案例以及手动触发对比按钮事件。 */
  _bindEvents() {
    document.getElementById("btn-cases-refresh")?.addEventListener("click", () => this.loadCases());
    document.getElementById("btn-cases-match")?.addEventListener("click", () => this._matchSimilar());
    document.getElementById("btn-case-compare")?.addEventListener("click", () => this._runCompare());
  }

  /** 按标签与胜负筛选条件从后端拉取案例列表并重绘左侧卡片栏。 */
  async loadCases() {
    const tag = document.getElementById("case-filter-tag")?.value.trim() || "";
    const outcome = document.getElementById("case-filter-outcome")?.value || "";
    try {
      const res = await api.listCases({ tag, outcome_tag: outcome, limit: 80 });
      this.cases = (res.items || []).map((c) => ({ case: c, similarity: null }));
      this._renderList();
    } catch (err) {
      showToast(`加载案例库失败：${err.message}`, true);
    }
  }

  /** 基于输入标的提取当前客观技术特征，向后端检索最相似的 Top-20 历史案例。 */
  async _matchSimilar() {
    const raw = document.getElementById("case-match-symbol")?.value.trim() || "";
    const sym = parseSymbol(raw);
    if (!sym) {
      showToast("请输入有效代码，如 000001.SZ", true);
      return;
    }
    // 匹配后顺便同步右侧“待对比标的”输入框，点击任意匹配结果即可直接与该标的同屏对比
    const cmpInput = document.getElementById("case-compare-symbol");
    if (cmpInput) cmpInput.value = sym.full_code;
    try {
      const res = await api.matchSimilarCases({
        code: sym.code,
        exchange: sym.exchange,
        tf: "1D",
        top_k: 20,
      });
      this.cases = (res.matches || []).map((m) => ({
        case: m.case,
        similarity: m.similarity,
      }));
      this._renderList();
      showToast(`匹配到 ${this.cases.length} 个相似历史案例`);
    } catch (err) {
      showToast(`相似案例匹配失败：${err.message}`, true);
    }
  }

  /** 渲染左侧案例卡片列表（含胜负徽标与可选相似度百分比），并通过事件委托处理点选对比。 */
  _renderList() {
    const box = document.getElementById("cases-list");
    if (!box) return;
    if (!this.cases.length) {
      box.innerHTML = '<div class="empty-hint">暂无匹配案例，可在「自选看盘 → 存经典案例」沉淀样本</div>';
      return;
    }
    box.innerHTML = this.cases
      .map((entry, idx) => {
        const c = entry.case || {};
        const isActive = this.selectedCase && this.selectedCase.id === c.id;
        const badgeCls = c.outcome_tag === "win" ? "badge-win" : c.outcome_tag === "loss" ? "badge-loss" : "badge-muted";
        const simBadge =
          entry.similarity !== null && entry.similarity !== undefined
            ? `<span class="badge badge-accent mono">${(Number(entry.similarity) * 100).toFixed(1)}%</span>`
            : "";
        const tags = Array.isArray(c.tags) ? c.tags.join(" · ") : "";
        return `
          <div class="case-card ${isActive ? "active" : ""}" data-idx="${idx}">
            <div class="row-between">
              <strong>${escHtml(c.title || "未命名案例")}</strong>
              <div class="row-gap">
                ${simBadge}
                <span class="badge ${badgeCls}">${escHtml(c.outcome_tag || "")}</span>
              </div>
            </div>
            <div class="muted small mono">${escHtml(c.full_code || `${c.code}.${c.exchange}`)} · ${escHtml(c.start_date || "")}~${escHtml(c.end_date || "")} (${escHtml(c.timeframe || "1D")})</div>
            <div class="muted small">${escHtml(tags)}</div>
          </div>`;
      })
      .join("");

    box.onclick = (e) => {
      const card = e.target.closest(".case-card");
      if (!card) return;
      const entry = this.cases[Number(card.dataset.idx)];
      if (!entry) return;
      this.selectedCase = entry.case;
      this._renderList();
      this._runCompare();
    };
  }

  /**
   * 并发拉取当前标的 K 线、历史案例截断 K 线及后端客观差异表，更新右侧双图与指标对照区。
   */
  async _runCompare() {
    if (!this.selectedCase) {
      showToast("请先从左侧选择一个经典案例", true);
      return;
    }
    const c = this.selectedCase;
    const titleEl = document.getElementById("case-detail-title");
    if (titleEl) {
      titleEl.textContent = `#${c.id} ${c.title} (${c.full_code || `${c.code}.${c.exchange}`})`;
    }

    // 若用户未填写对比代码，则默认拿该案例同一标的的当前最新走势与其历史切片做自对比
    const rawSym = document.getElementById("case-compare-symbol")?.value.trim() || `${c.code}.${c.exchange}`;
    const sym = parseSymbol(rawSym) || { code: c.code, exchange: c.exchange, full_code: `${c.code}.${c.exchange}` };
    const curLbl = document.getElementById("cmp-cur-label");
    const caseLbl = document.getElementById("cmp-case-label");
    if (curLbl) curLbl.textContent = sym.full_code;
    if (caseLbl) caseLbl.textContent = `${c.full_code || `${c.code}.${c.exchange}`} @ ${c.end_date}`;

    // 三路并发请求且互不阻塞：历史案例强制携带 asOfDate，严禁泄漏案例结束日之后的未来 K 线
    const [curBarsRes, caseBarsRes, cmpRes] = await Promise.allSettled([
      api.getBars(sym.exchange, sym.code, { tf: c.timeframe || "1D", adj: "qfq", limit: 120 }),
      api.getBars(c.exchange, c.code, {
        tf: c.timeframe || "1D",
        adj: "qfq",
        limit: 120,
        asOfDate: c.end_date,
      }),
      api.compareCase({
        case_id: c.id,
        code: sym.code,
        exchange: sym.exchange,
        tf: c.timeframe || "1D",
      }),
    ]);

    if (curBarsRes.status === "fulfilled" && curBarsRes.value.bars?.length) {
      this.curChart.render(curBarsRes.value.bars, { isIntraday: /m$/i.test(c.timeframe || "1D") });
    }
    if (caseBarsRes.status === "fulfilled" && caseBarsRes.value.bars?.length) {
      this.caseChart.render(caseBarsRes.value.bars, { isIntraday: /m$/i.test(c.timeframe || "1D") });
    }

    const wrap = document.getElementById("case-diff-table-wrap");
    if (!wrap) return;
    if (cmpRes.status !== "fulfilled") {
      wrap.innerHTML = `<div class="empty-hint">对比失败：${escHtml(cmpRes.reason?.message || "")}</div>`;
      return;
    }

    const cmp = cmpRes.value;
    const rows = cmp.raw_diff_table || [];
    const sc = cmp.case_summary?.structured_content || {};
    const pa = cmp.pa_comparison || {};
    const simPct = cmp.similarity != null ? `${(Number(cmp.similarity) * 100).toFixed(1)}%` : "--";

    // 渲染“0% AI 纯客观相似度摘要 + 结构化复盘要点 + 逐项指标差值表”
    wrap.innerHTML = `
      <div class="mini-card" style="margin-bottom:8px;">
        <div class="row-between">
          <strong>客观特征相似度：<span class="mono">${simPct}</span>（匹配 ${escHtml(cmp.matched_features ?? 0)} 项，0% AI）</strong>
          <span class="muted small">PA回撤：当前 ${escHtml(pa.current_pullback_state || "NONE")} vs 案例 ${escHtml(pa.case_pullback_state || "NONE")}</span>
        </div>
        <div class="muted small">形态：${escHtml(sc.setup_summary || "--")} ｜ 触发：${escHtml(sc.entry_logic || "--")} ｜ 风控：${escHtml(sc.risk_control || "--")}</div>
      </div>
      <table class="mono">
        <thead>
          <tr><th>指标</th><th>当前 (${escHtml(sym.full_code)})</th><th>历史案例</th><th>差值 (当前-案例)</th></tr>
        </thead>
        <tbody>
          ${rows
            .map((r) => {
              const cls = r.diff > 0 ? "up" : r.diff < 0 ? "down" : "";
              const diffStr = r.diff != null ? `${r.diff > 0 ? "+" : ""}${fmtVal(r.diff, r.unit)}` : "N/A";
              return `<tr>
                <td>${escHtml(r.label || r.metric)}</td>
                <td>${escHtml(fmtVal(r.current, r.unit))}</td>
                <td>${escHtml(fmtVal(r.case, r.unit))}</td>
                <td class="${cls}">${escHtml(diffStr)}</td>
              </tr>`;
            })
            .join("")}
        </tbody>
      </table>`;
  }
}
