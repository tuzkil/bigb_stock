/**
 * @fileoverview 受限安全公式指标实验室（DSL Lab）交互视图模块。
 *
 * 模块定位：
 *   - 对应暗色 Web 终端的「公式实验室」视图（`#view-dsl-lab`）。
 *   - 提供安全公式 DSL（后端零 `eval`/`exec` 白名单递归下降 AST 解析器）的在线编辑、
 *     示例模板快速载入、AI 转译（将 TradingView Pine Script / 通达信公式转译为受限 DSL 并自动验语法）、
 *     实时回放绘图（主图叠加 + 副图 + K 线买卖信号箭头 + 最近 60 条触发明细表）以及持久化入库管理。
 *   - 支持将自定义公式开启“收线警报”，供 `bigb-batch` 盘后或周期收线扫描触发通知。
 *
 * 依赖的 API / DOM 契约：
 *   - API：`api.getBars`、`api.runDsl`、`api.translateDsl`、`api.listCustomIndicators`、
 *     `api.upsertCustomIndicator`、`api.deleteCustomIndicator`。
 *   - DOM：`#dsl-name`、`#dsl-formula`、`#dsl-symbol`、`#dsl-tf`、`#dsl-mode`、`#dsl-alert-enabled`、
 *     `#dsl-alert-tf`、`#dsl-translate-src`、`#dsl-run-meta`、`#dsl-chart-main`、`#dsl-chart-subpanes`、
 *     `#dsl-signals-table`、`#dsl-saved-list` 及 `[data-dsl-sample]` 等交互控件。
 */
import { api, escHtml, parseSymbol, showToast } from "./api.js?v=20261208c";
import { TerminalChartController } from "./chart.js?v=20261208c";

/** 内置教学与快速试跑 DSL 示例模板（均通过后端安全 AST 白名单校验） */
const DSL_SAMPLES = {
  ema_cross: {
    name: "ema_cross_signal",
    formula: [
      "FAST := EMA(C, 10);",
      "SLOW := EMA(C, 20);",
      'PLOT(FAST, "EMA10", color="#f59e0b", pane="main");',
      'PLOT(SLOW, "EMA20", color="#2962ff", pane="main");',
      "BUY_COND := CROSS(FAST, SLOW) AND TRF > 1.0;",
      'SIGNAL(BUY_COND, "BUY", label="金叉放量");',
    ].join("\n"),
  },
  boll_break: {
    name: "dual_boll_breakout",
    formula: [
      "U2, M2, L2 := BOLL(C, 20, 2.0);",
      "U1, M1, L1 := BOLL(C, 20, 1.0);",
      'PLOT(U2, "BOLL上轨2", color="#2962ff", pane="main");',
      'PLOT(M2, "BOLL中轨", color="#94a3b8", pane="main");',
      'PLOT(U1, "BOLL上轨1", color="#f59e0b", pane="main");',
      "BW := (U2 - L2) / M2 * 100;",
      'PLOT(BW, "BBW%", color="#26c6da", pane="sub");',
      "TRIG := CROSS(C, U1) AND C > M2 AND AMP < 8;",
      'SIGNAL(TRIG, "BUY", label="布林突破");',
    ].join("\n"),
  },
};

/**
 * 受限安全公式实验室视图控制器。
 */
export class DslLabView {
  /** 初始化已保存指标缓存与实验室独立 K 线控制器，并绑定全部表单事件。 */
  constructor() {
    this.saved = [];
    this.chart = new TerminalChartController(
      document.getElementById("dsl-chart-main"),
      document.getElementById("dsl-chart-subpanes"),
      null
    );
    this._bindEvents();
  }

  /** 绑定示例模板填充、试跑绘图、保存入库与 AI 公式转译按钮事件。 */
  _bindEvents() {
    document.querySelectorAll("[data-dsl-sample]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const key = btn.dataset.dslSample;
        const tpl = DSL_SAMPLES[key];
        if (!tpl) return;
        const nameEl = document.getElementById("dsl-name");
        const formulaEl = document.getElementById("dsl-formula");
        if (nameEl) nameEl.value = tpl.name;
        if (formulaEl) formulaEl.value = tpl.formula;
      });
    });

    document.getElementById("btn-dsl-run")?.addEventListener("click", () => this.runFormula());
    document.getElementById("btn-dsl-save")?.addEventListener("click", () => this.saveIndicator());
    document.getElementById("btn-dsl-translate")?.addEventListener("click", () => this.translateFormula());
  }

  /** 从 PostgreSQL 拉取全部已保存自定义 DSL 指标列表，渲染加载/删除卡片并绑定事件委托。 */
  async loadSaved() {
    const box = document.getElementById("dsl-saved-list");
    if (!box) return;
    try {
      const res = await api.listCustomIndicators();
      this.saved = res.items || [];
      if (!this.saved.length) {
        box.innerHTML = '<div class="empty-hint">暂无已保存自定义指标</div>';
        return;
      }
      box.innerHTML = this.saved
        .map((ind, idx) => {
          const alertBadge = ind.alert_enabled
            ? `<span class="badge badge-win">收线警报 ${escHtml(ind.alert_timeframe || "1D")}</span>`
            : `<span class="badge badge-muted">仅绘图</span>`;
          return `
            <div class="mini-card">
              <div class="row-between">
                <div>
                  <strong class="mono">${escHtml(ind.name)}</strong>
                  <span class="badge badge-muted">${escHtml(ind.display_mode || "overlay")}</span>
                  ${alertBadge}
                </div>
                <div class="row-gap">
                  <button class="btn btn-xs" data-load-idx="${idx}">加载</button>
                  <button class="btn btn-xs btn-danger" data-del-name="${escHtml(ind.name)}">删除</button>
                </div>
              </div>
            </div>`;
        })
        .join("");

      box.onclick = async (e) => {
        // 加载已有公式到编辑区（同时回填展示模式与收线警报开关）
        const loadBtn = e.target.closest("[data-load-idx]");
        if (loadBtn) {
          const item = this.saved[Number(loadBtn.dataset.loadIdx)];
          if (!item) return;
          const setVal = (id, v) => {
            const el = document.getElementById(id);
            if (el) el.value = v ?? "";
          };
          setVal("dsl-name", item.name);
          setVal("dsl-formula", item.formula);
          setVal("dsl-mode", item.display_mode || "overlay");
          setVal("dsl-alert-tf", item.alert_timeframe || "1D");
          const chk = document.getElementById("dsl-alert-enabled");
          if (chk) chk.checked = Boolean(item.alert_enabled);
          showToast(`已加载公式：${item.name}`);
          return;
        }
        // 删除操作需经浏览器二次确认，防止误删已绑定收线警报的指标
        const delBtn = e.target.closest("[data-del-name]");
        if (delBtn) {
          const name = delBtn.dataset.delName;
          if (!window.confirm(`确认删除自定义指标 ${name}？`)) return;
          try {
            await api.deleteCustomIndicator(name);
            showToast(`已删除指标：${name}`);
            await this.loadSaved();
          } catch (err) {
            showToast(`删除失败：${err.message}`, true);
          }
        }
      };
    } catch (err) {
      box.innerHTML = `<div class="empty-hint">加载失败：${escHtml(err.message)}</div>`;
    }
  }

  /**
   * 对指定标的与周期拉取前复权 K 线，提交给后端零 eval 安全引擎求值，
   * 并将返回的主图线、副图线、买卖信号箭头与明细表同步呈现在实验室画布上。
   */
  async runFormula() {
    const symRaw = document.getElementById("dsl-symbol")?.value.trim() || "000001.SZ";
    const sym = parseSymbol(symRaw);
    if (!sym) {
      showToast("请输入有效股票代码，如 000001.SZ", true);
      return;
    }
    const tf = document.getElementById("dsl-tf")?.value.trim() || "1D";
    const formula = document.getElementById("dsl-formula")?.value || "";
    const metaEl = document.getElementById("dsl-run-meta");
    if (metaEl) metaEl.textContent = "计算中...";
    try {
      // 先从行情湖拉取目标周期 K 线，再连同公式文本提交 /api/v1/indicators/dsl/run 求值
      const barRes = await api.getBars(sym.exchange, sym.code, { tf, adj: "qfq", limit: 180 });
      const bars = barRes.bars || [];
      if (!bars.length) {
        showToast(`未找到 ${sym.full_code} (${tf}) 的 K 线数据`, true);
        return;
      }
      const dslRes = await api.runDsl({ formula, bars, tf });
      this.chart.render(bars, {
        indicators: dslRes,
        markers: dslRes.markers || [],
        isIntraday: /m$/i.test(tf),
      });
      const signals = dslRes.signals || [];
      if (metaEl) {
        metaEl.textContent = `${sym.full_code} · ${tf} · ${bars.length} 根K · ${signals.length} 个信号`;
      }
      this._renderSignalsTable(signals);
    } catch (err) {
      if (metaEl) metaEl.textContent = "语法/安全校验未通过";
      showToast(`DSL 执行失败：${err.message}`, true);
    }
  }

  /**
   * 渲染 DSL `SIGNAL(...)` 命中历史记录表（倒序展示最近 60 条，标注最新一根触发状态）。
   * @param {Array<object>} signals 后端返回的信号事件列表
   */
  _renderSignalsTable(signals) {
    const box = document.getElementById("dsl-signals-table");
    if (!box) return;
    if (!signals.length) {
      box.innerHTML = '<div class="empty-hint">当前区间内未触发 SIGNAL 信号</div>';
      return;
    }
    // 拷贝后倒序，避免原地反转后端响应数组
    const recent = [...signals].reverse().slice(0, 60);
    box.innerHTML = `
      <table class="mono">
        <thead>
          <tr><th>时间</th><th>方向</th><th>标签</th><th>价格</th><th>最新一根</th></tr>
        </thead>
        <tbody>
          ${recent
            .map((s) => {
              const cls = s.direction === "BUY" ? "up" : "down";
              return `<tr>
                <td>${escHtml(s.time || s.trade_date || "")}</td>
                <td class="${cls}"><strong>${escHtml(s.direction || "")}</strong></td>
                <td>${escHtml(s.label || "")}</td>
                <td>${s.price != null ? Number(s.price).toFixed(2) : "--"}</td>
                <td>${s.is_latest ? "YES" : ""}</td>
              </tr>`;
            })
            .join("")}
        </tbody>
      </table>`;
  }

  /** 将当前编辑区的自定义 DSL 指标提交后端执行 AST 安全校验后 upsert 持久化。 */
  async saveIndicator() {
    const name = document.getElementById("dsl-name")?.value.trim() || "";
    const formula = document.getElementById("dsl-formula")?.value.trim() || "";
    const display_mode = document.getElementById("dsl-mode")?.value || "overlay";
    const alert_enabled = Boolean(document.getElementById("dsl-alert-enabled")?.checked);
    const alert_timeframe = document.getElementById("dsl-alert-tf")?.value || "1D";
    if (!name || !formula) {
      showToast("指标名称与公式内容不能为空", true);
      return;
    }
    try {
      await api.upsertCustomIndicator({
        name,
        display_mode,
        formula,
        alert_enabled,
        alert_timeframe: alert_enabled ? alert_timeframe : null,
      });
      showToast(`指标 ${name} 已通过 AST 安全校验并入库`);
      await this.loadSaved();
    } catch (err) {
      showToast(`保存失败：${err.message}`, true);
    }
  }

  /**
   * 调用后端 AI 转译接口将用户粘贴的 Pine Script / 通达信公式翻译为受限 DSL，
   * 后端会自动跑一遍 AST 语法校验，前端回填编辑器并提示是否校验通过。
   */
  async translateFormula() {
    const src = document.getElementById("dsl-translate-src")?.value.trim() || "";
    if (!src) {
      showToast("请先粘贴 Pine Script 或通达信公式", true);
      return;
    }
    try {
      const res = await api.translateDsl({ source_formula: src, source_lang: "auto" });
      if (res.dsl) {
        const editor = document.getElementById("dsl-formula");
        if (editor) editor.value = res.dsl;
      }
      if (res.valid) {
        showToast("AI 转译完成并通过受限 DSL 语法校验");
      } else {
        showToast(`转译结果未通过校验：${res.error || "未知错误"}`, true);
      }
    } catch (err) {
      showToast(`AI 转译失败：${err.message}`, true);
    }
  }
}
