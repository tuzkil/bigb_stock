/**
 * @fileoverview 短线情绪看板视图模块（连板天梯、炸板池、主线题材与龙虎榜）。
 *
 * 模块定位：
 *   - 对应暗色 Web 终端的「情绪看板」视图（`#view-sentiment`）。
 *   - 通过只读数据集接口 `/api/v1/datasets/{name}` 并发拉取当日不可回补的短线盘面快照，
 *     并在顶部 KPI 条与四张数据表中展示；支持点击含股票代码的任意行，直接联动跳转回看盘视图。
 *
 * 依赖的 API / DOM 契约：
 *   - API：`api.getDataset`（查询 `market_sentiment`/`shortline_daily_market`、`limit_ladder`、
 *     `limit_broken`、`theme_sector`、`lhb_detail`）。
 *   - DOM：`#sentiment-date-input`、`#btn-sentiment-refresh`、`#sentiment-kpi-strip`、
 *     `#tbl-limit-ladder`、`#tbl-limit-broken`、`#tbl-theme-sector`、`#tbl-lhb-detail`。
 */
import { api, escHtml, parseSymbol, showToast } from "./api.js?v=20261208c";

/**
 * 通用行情湖表格渲染器：自动嗅探首行列名（隐藏冗余 `raw_json` 列），最多展示前 `maxCols` 列，
 * 并为可解析出合法 A 股代码的记录行注入 `data-sym` 以便点击跳转看盘。
 *
 * @param {string} containerId 目标容器元素 ID
 * @param {Array<object>} rows 后端返回的数据行数组
 * @param {object} [opts={}] 可选配置：`onSelectSymbol(code, exchange)` 回调与最大列数限制
 */
function renderGenericTable(containerId, rows, { onSelectSymbol = null, maxCols = 8 } = {}) {
  const el = document.getElementById(containerId);
  if (!el) return;
  if (!Array.isArray(rows) || !rows.length) {
    el.innerHTML = '<div class="empty-hint">当日暂无数据（请先运行短线插件采集）</div>';
    return;
  }
  // 过滤底层原始 JSON 字符串列，避免撑爆暗色窄屏表格布局
  const allCols = Object.keys(rows[0]).filter((c) => c !== "raw_json");
  const cols = allCols.slice(0, maxCols);
  el.innerHTML = `
    <table class="mono">
      <thead>
        <tr>${cols.map((c) => `<th>${escHtml(c)}</th>`).join("")}</tr>
      </thead>
      <tbody>
        ${rows
          .slice(0, 80)
          .map((row) => {
            // 优先取规范 full_code，否则回退拼接 code+exchange 或裸 code 供 parseSymbol 识别
            const codeVal = row.full_code || (row.code && row.exchange ? `${row.code}.${row.exchange}` : row.code || "");
            const clickable = codeVal && parseSymbol(codeVal) ? `data-sym="${escHtml(codeVal)}" style="cursor:pointer"` : "";
            return `<tr ${clickable}>${cols
              .map((c) => {
                const v = row[c];
                const txt = typeof v === "number" ? (Number.isInteger(v) ? String(v) : v.toFixed(2)) : String(v ?? "");
                return `<td>${escHtml(txt)}</td>`;
              })
              .join("")}</tr>`;
          })
          .join("")}
      </tbody>
    </table>`;

  // 通过事件委托实现行点击跳转看盘，避免为每行重复绑定监听器
  if (onSelectSymbol) {
    el.onclick = (e) => {
      const tr = e.target.closest("tr[data-sym]");
      if (!tr) return;
      const sym = parseSymbol(tr.dataset.sym);
      if (sym) onSelectSymbol(sym.code, sym.exchange);
    };
  }
}

/**
 * 短线情绪看板视图控制器。
 */
export class SentimentView {
  /**
   * @param {object} [opts={}]
   * @param {Function|null} [opts.onSelectSymbol=null] 点击表格标的时回调 `(code, exchange)`
   */
  constructor({ onSelectSymbol = null } = {}) {
    this.onSelectSymbol = onSelectSymbol;
    document.getElementById("btn-sentiment-refresh")?.addEventListener("click", () => this.load());
  }

  /**
   * 按输入框指定交易日（留空则由后端取最新分区）并发加载五类短线数据集，
   * 各板块独立容错渲染，互不因单一数据源缺失而白屏。
   */
  async load() {
    // 兼容用户输入的 YYYY-MM-DD 与 YYYYMMDD，统一转为无连字符格式
    const td = document.getElementById("sentiment-date-input")?.value.trim().replaceAll("-", "") || "";
    const [mktRes, ladderRes, brokenRes, themeRes, lhbRes] = await Promise.allSettled([
      // 优先读取插件化数据集 market_sentiment，缺失时向后兼容旧表名 shortline_daily_market
      api.getDataset("market_sentiment", td).catch(() => api.getDataset("shortline_daily_market", td)),
      api.getDataset("limit_ladder", td),
      api.getDataset("limit_broken", td),
      api.getDataset("theme_sector", td),
      api.getDataset("lhb_detail", td),
    ]);

    this._renderKpis(mktRes.status === "fulfilled" ? mktRes.value : null);
    renderGenericTable(
      "tbl-limit-ladder",
      ladderRes.status === "fulfilled" ? ladderRes.value.rows : [],
      { onSelectSymbol: this.onSelectSymbol }
    );
    renderGenericTable(
      "tbl-limit-broken",
      brokenRes.status === "fulfilled" ? brokenRes.value.rows : [],
      { onSelectSymbol: this.onSelectSymbol }
    );
    renderGenericTable(
      "tbl-theme-sector",
      themeRes.status === "fulfilled" ? themeRes.value.rows : [],
      { onSelectSymbol: this.onSelectSymbol }
    );
    renderGenericTable(
      "tbl-lhb-detail",
      lhbRes.status === "fulfilled" ? lhbRes.value.rows : [],
      { onSelectSymbol: this.onSelectSymbol }
    );

    // 三大核心情绪数据集全部缺失时给出采集提示
    if (
      mktRes.status === "rejected" &&
      ladderRes.status === "rejected" &&
      themeRes.status === "rejected"
    ) {
      showToast("短线情绪数据集尚未采集（可运行 bigb plugin ingest）");
    }
  }

  /**
   * 渲染顶部市场情绪 KPI 卡片条（取最新一条汇总记录的前 8 个核心指标字段）。
   * @param {object|null} payload 后端数据集响应体
   */
  _renderKpis(payload) {
    const strip = document.getElementById("sentiment-kpi-strip");
    if (!strip) return;
    const rows = payload?.rows || [];
    if (!rows.length) {
      strip.innerHTML = '<div class="empty-hint">暂无市场情绪摘要数据</div>';
      return;
    }
    const latest = rows[rows.length - 1];
    const entries = Object.entries(latest).slice(0, 8);
    strip.innerHTML = entries
      .map(([k, v]) => {
        const display =
          typeof v === "number" ? (Number.isInteger(v) ? String(v) : v.toFixed(2)) : String(v ?? "--");
        return `
          <div class="kpi-card">
            <div class="kpi-label">${escHtml(k)}</div>
            <div class="kpi-val mono">${escHtml(display)}</div>
          </div>`;
      })
      .join("");
  }
}
