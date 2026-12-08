/**
 * @fileoverview 基于 TradingView Lightweight Charts 的暗色金融 K 线图表控制器。
 *
 * 模块定位：
 *   - 封装跨视图复用的图表渲染引擎（被看盘页 `TerminalView`、案例双图对比 `CasesView`、
 *     以及 DSL 指标实验室 `DslLabView` 共同使用）。
 *   - 采用 A 股红涨绿跌配色（`#ef5350` 阳线 / `#26a69a` 阴线）与 TradingView 暗色主题（`#131722`）。
 *   - 支持：主图蜡烛线 + 底部 18% 独立比例成交量柱、多实例主图叠加线（双布林带上下轨虚线 + 中轨实线、
 *     均线/EMA、DSL PLOT）、价格行为/DSL 买卖箭头标记、自选水平价位线（买区上下沿/突破价/硬止损）、
 *     最多 3 个时间轴联动副图（ATR/ATR_PCT/HV/BBW/DSL 副图）、十字光标 HUD 实时读数与容器自适应缩放。
 *
 * 依赖的全局对象 / DOM 契约：
 *   - 依赖本地打包的 `window.LightweightCharts`（来自 `web/vendor/lightweight-charts.standalone.production.js`）。
 *   - 外部需传入主图容器 `mainContainer`、可选副图容器 `subpanesContainer` 及可选 HUD 元素 `hudEl`。
 */

/** 主图多实例指标与副图默认轮换调色板（确保双布林/多均线在暗色背景上具备高对比度） */
const OVERLAY_COLORS = [
  "#2962ff",
  "#f59e0b",
  "#ab47bc",
  "#26c6da",
  "#ec4899",
  "#66bb6a",
  "#ff7043",
  "#8d6e63",
];

/** 将线型名/数值映射为 Lightweight Charts LineStyle（0=实线、1=点线、2=虚线）。 */
function resolveLineStyle(raw, fallback = 0) {
  if (raw === 0 || raw === 1 || raw === 2 || raw === 3 || raw === 4) return raw;
  const s = String(raw || "").trim().toLowerCase();
  if (s === "solid" || s === "-") return 0;
  if (s === "dotted" || s === ":") return 1;
  if (s === "dashed" || s === "--") return 2;
  return fallback;
}

/** 将 Unix 秒级时间戳按东八区（Asia/Shanghai）格式化，确保 A 股分钟线显示 09:35~15:00 而非 UTC。 */
function fmtShanghaiTime(unixSec, { withDate = true } = {}) {
  const n = Number(unixSec);
  if (!Number.isFinite(n)) return String(unixSec ?? "");
  const d = new Date((n + 8 * 3600) * 1000);
  const pad = (x) => String(x).padStart(2, "0");
  const mm = pad(d.getUTCMonth() + 1);
  const dd = pad(d.getUTCDate());
  const hh = pad(d.getUTCHours());
  const mi = pad(d.getUTCMinutes());
  return withDate ? `${mm}-${dd} ${hh}:${mi}` : `${hh}:${mi}`;
}

/**
 * 构造 TradingView 暗色风格的基础图表配置（主图与副图共用以保证视觉和刻度对齐）。
 * @param {number} width 容器宽度（像素）
 * @param {number} height 容器高度（像素）
 * @param {boolean} isIntraday 是否为分钟级盘中周期（开启后时间轴按东八区显示时分）
 * @returns {object} Lightweight Charts `createChart` 配置对象
 */
function baseChartOptions(width, height, isIntraday) {
  const opts = {
    width: Math.max(240, width || 600),
    height: Math.max(110, height || 340),
    layout: {
      background: { color: "#131722" },
      textColor: "#d1d4dc",
      fontFamily: "ui-monospace, SFMono-Regular, Menlo, monospace",
      fontSize: 11,
    },
    grid: {
      vertLines: { color: "#1e222d" },
      horzLines: { color: "#1e222d" },
    },
    crosshair: {
      mode: 0,
      vertLine: { color: "#4c525e", width: 1, style: 2, labelBackgroundColor: "#2962ff" },
      horzLine: { color: "#4c525e", width: 1, style: 2, labelBackgroundColor: "#2962ff" },
    },
    rightPriceScale: { borderColor: "#2a2e39" },
    timeScale: {
      borderColor: "#2a2e39",
      timeVisible: Boolean(isIntraday),
      secondsVisible: false,
    },
  };
  if (isIntraday) {
    opts.localization = {
      timeFormatter: (t) => (typeof t === "number" ? fmtShanghaiTime(t, { withDate: true }) : String(t)),
    };
    opts.timeScale.tickMarkFormatter = (t, tickMarkType) => {
      if (typeof t !== "number") return String(t);
      // 日界刻度（0=Year, 1=Month, 2=DayOfMonth）显示月-日，其余分钟刻度显示时:分
      return tickMarkType <= 2
        ? fmtShanghaiTime(t, { withDate: true }).slice(0, 5)
        : fmtShanghaiTime(t, { withDate: false });
    };
  }
  return opts;
}

/**
 * 格式化 HUD 展示数值；无效数值回退为 `"--"`。
 * @param {any} v 原始值
 * @param {number} [digits=2] 保留小数位
 * @returns {string}
 */
function fmtNum(v, digits = 2) {
  if (v === null || v === undefined || Number.isNaN(Number(v))) return "--";
  return Number(v).toFixed(digits);
}

/**
 * 将后端返回的按 K 线索引对齐的数组转换为 Lightweight Charts `{ time, value }` 点列，
 * 自动剔除前置预热期的 `null`/`NaN` 空洞，避免折线图报错或断轴。
 *
 * @param {Array<string|number>} times K 线时间戳数组
 * @param {Array<number|null>} values 与 `times` 等长的指标值数组
 * @returns {Array<{time: string|number, value: number}>}
 */
function extractPointSeries(times, values) {
  const out = [];
  if (!Array.isArray(times) || !Array.isArray(values)) return out;
  const len = Math.min(times.length, values.length);
  for (let i = 0; i < len; i++) {
    const val = values[i];
    if (val !== null && val !== undefined && Number.isFinite(Number(val))) {
      out.push({ time: times[i], value: Number(val) });
    }
  }
  return out;
}

/**
 * 构造与主图 `times` 等长的副图序列：空洞位置保留 `{ time }` 占位（Lightweight Charts v4 WhitespaceData），
 * 确保前导预热期或尾部缺失 L2 分区时，副图逻辑索引仍与主图 K 线 100% 像素级对齐。
 */
function extractSubpaneSeries(times, values) {
  const data = [];
  let count = 0;
  if (!Array.isArray(times) || !Array.isArray(values)) return { data, count };
  const len = Math.min(times.length, values.length);
  for (let i = 0; i < len; i++) {
    const val = values[i];
    if (val !== null && val !== undefined && Number.isFinite(Number(val))) {
      data.push({ time: times[i], value: Number(val) });
      count++;
    } else {
      data.push({ time: times[i] });
    }
  }
  return { data, count };
}

/**
 * 暗色交互 K 线图表控制器，管理主图、副图生命周期与事件联动。
 */
export class TerminalChartController {
  /**
   * @param {HTMLElement|null} mainContainer 主图挂载节点
   * @param {HTMLElement|null} subpanesContainer 副图挂载节点（可为 null）
   * @param {HTMLElement|null} [hudEl=null] 顶部 OHLC/AMP/TR/TRF 十字光标读数栏
   */
  constructor(mainContainer, subpanesContainer, hudEl = null) {
    this.mainEl = mainContainer;
    this.subEl = subpanesContainer;
    this.hudEl = hudEl;
    this.chart = null;
    this.candleSeries = null;
    this.volSeries = null;
    this.overlaySeries = [];
    this.priceLines = [];
    this.subCharts = [];
    /** 按时间键索引的原始 bar 字典，用于十字光标悬停时 O(1) 反查扩展字段（AMP/TR/TRF） */
    this.barsByTime = new Map();
    this.lastBars = [];
    this.resizeObserver = null;
    /** 防止主图与多副图时间轴范围同步时形成重入死循环的互斥标志 */
    this._syncingRange = false;
    /** 可选交互画线与尺子图层（由 TerminalView 挂载） */
    this.drawingLayer = null;
  }

  /** 彻底销毁当前主图、所有副图与 ResizeObserver，释放 Canvas 内存避免重复渲染泄漏。 */
  destroy() {
    if (this.drawingLayer) this.drawingLayer.detach();
    if (this.resizeObserver) {
      this.resizeObserver.disconnect();
      this.resizeObserver = null;
    }
    this._clearSubpanes();
    if (this.chart) {
      this.chart.remove();
      this.chart = null;
    }
    this.candleSeries = null;
    this.volSeries = null;
    this.overlaySeries = [];
    this.priceLines = [];
    if (this.hudEl) this.hudEl.innerHTML = "";
  }

  /** 销毁全部副图图表实例并清空副图 DOM 容器。 */
  _clearSubpanes() {
    for (const item of this.subCharts) {
      try {
        item.chart.remove();
      } catch {
        // 忽略单个副图已提前卸载导致的清理异常
      }
    }
    this.subCharts = [];
    if (this.subEl) this.subEl.innerHTML = "";
  }

  /**
   * 全量渲染 K 线主图、成交量柱、多实例主图叠加线、信号标记、自选价位线与联动副图。
   *
   * @param {Array<object>} bars 后端返回的 K 线对象数组（按时间升序）
   * @param {object} [opts={}] 附加渲染参数（indicators、watchItem、markers、isIntraday）
   */
  render(bars, { indicators = null, watchItem = null, markers = null, isIntraday = false, drawingKey = "" } = {}) {
    if (!window.LightweightCharts || !this.mainEl) return;
    this.destroy();
    this.lastBars = Array.isArray(bars) ? bars : [];
    this.barsByTime.clear();

    const visiblePanes =
      this.subEl && indicators && Array.isArray(indicators.panes)
        ? indicators.panes.filter((p) => p && p.visible !== false).slice(0, 4)
        : [];
    const subTotalHeight = visiblePanes.length * 116;
    const wrapEl = this.mainEl.parentElement || this.mainEl;
    const width = wrapEl.clientWidth || this.mainEl.clientWidth || 640;
    const wrapHeight = wrapEl.clientHeight || this.mainEl.clientHeight || 460;
    // 预先为可见副图预留固定高度，避免主图撑满父容器后把 X 轴与副图挤出 overflow:hidden 视口之外
    const height = Math.max(200, wrapHeight - subTotalHeight);
    this.chart = window.LightweightCharts.createChart(
      this.mainEl,
      baseChartOptions(width, height, isIntraday)
    );

    // 1. 主图蜡烛线：遵循 A 股习惯采用红涨（#ef5350）绿跌（#26a69a）
    this.candleSeries = this.chart.addCandlestickSeries({
      upColor: "#ef5350",
      downColor: "#26a69a",
      borderUpColor: "#ef5350",
      borderDownColor: "#26a69a",
      wickUpColor: "#ef5350",
      wickDownColor: "#26a69a",
    });

    // 2. 底部半透明成交量柱：使用独立价格轴 vol_scale 并限定在底部 18% 高度区间，避免遮挡 K 线实体
    this.volSeries = this.chart.addHistogramSeries({
      priceFormat: { type: "volume" },
      priceScaleId: "vol_scale",
    });
    this.chart.priceScale("vol_scale").applyOptions({
      scaleMargins: { top: 0.82, bottom: 0.0 },
    });

    const candleData = [];
    const volData = [];
    const times = [];

    for (const b of this.lastBars) {
      const t = b.time;
      times.push(t);
      this.barsByTime.set(String(t), b);
      const isUp = Number(b.close) >= Number(b.open);
      candleData.push({
        time: t,
        open: Number(b.open),
        high: Number(b.high),
        low: Number(b.low),
        close: Number(b.close),
      });
      volData.push({
        time: t,
        value: Number(b.vol || 0),
        color: isUp ? "rgba(239, 83, 80, 0.35)" : "rgba(38, 166, 154, 0.35)",
      });
    }

    this.candleSeries.setData(candleData);
    this.volSeries.setData(volData);

    // 3. 多实例主图叠加线（支持双布林带 upper/mid/lower、MA、EMA 及 DSL PLOT 主图序列）
    if (indicators && Array.isArray(indicators.overlays)) {
      let colorIdx = 0;
      for (const ov of indicators.overlays) {
        if (ov.visible === false) continue;
        const baseColor = (ov.style && ov.style.color) || OVERLAY_COLORS[colorIdx % OVERLAY_COLORS.length];
        colorIdx++;
        const ovStyle = ov.style || {};
        const customColors = ovStyle.colors && typeof ovStyle.colors === "object" ? ovStyle.colors : {};
        const customWidth = Number(ovStyle.lineWidth || ovStyle.line_width || 0);
        const hasCustomLineStyle = ovStyle.lineStyle !== undefined || ovStyle.line_style !== undefined;
        const customLineStyle = resolveLineStyle(ovStyle.lineStyle ?? ovStyle.line_style, 0);

        const seriesObj = ov.series || {};
        const keys = Array.isArray(seriesObj) ? ["value"] : Object.keys(seriesObj);
        const isMultiLineGroup = keys.length > 1 && !keys.includes("upper") && !keys.includes("lower");
        let subIdx = 0;
        for (const key of keys) {
          const arr = Array.isArray(seriesObj) ? seriesObj : seriesObj[key];
          const pts = extractPointSeries(times, arr);
          if (!pts.length) continue;
          // 通道类指标上下轨默认虚线，用户显式指定 style.lineStyle/lineWidth/colors 时完全遵循用户设定
          const isBandEdge = key === "upper" || key === "lower";
          const lineColor = customColors[key]
            || (isMultiLineGroup ? OVERLAY_COLORS[(subIdx++) % OVERLAY_COLORS.length] : baseColor);
          const lineWidth = customWidth > 0 ? Math.max(1, Math.min(4, customWidth)) : (isBandEdge ? 1 : 2);
          const lineStyle = hasCustomLineStyle ? customLineStyle : (isBandEdge ? 2 : 0);
          const lineTitle = isMultiLineGroup
            ? key.replace("_", "").toUpperCase()
            : keys.length === 1
              ? (ov.label || ov.instance_id || "")
              : "";
          const line = this.chart.addLineSeries({
            color: lineColor,
            lineWidth,
            lineStyle,
            priceLineVisible: false,
            lastValueVisible: key === "mid" || keys.length === 1 || isMultiLineGroup,
            title: lineTitle,
          });
          line.setData(pts);
          this.overlaySeries.push(line);
        }
      }
    }

    // 4. K 线信号标记（价格行为 PA / DSL BUY & SELL 箭头）：优先按 bar 索引对齐并强制升序排序
    //    Lightweight Charts 要求 setMarkers 输入严格按时间单调递增，否则会静默丢弃或渲染错位
    const allMarkers = [];
    const srcMarkers = markers || (indicators && indicators.markers) || [];
    for (const m of srcMarkers) {
      const idx = Number.isInteger(m.index) && m.index >= 0 && m.index < times.length ? m.index : null;
      const t = idx !== null ? times[idx] : m.time;
      if (t === undefined || t === null) continue;
      const dir = String(m.direction || m.side || "BUY").toUpperCase();
      const isSell = dir === "SELL";
      allMarkers.push({
        _ord: idx !== null ? idx : 0,
        time: t,
        position: m.position || (isSell ? "aboveBar" : "belowBar"),
        color: m.color || (isSell ? "#26a69a" : "#ef5350"),
        shape: m.shape || (isSell ? "arrowDown" : "arrowUp"),
        text: m.text || m.label || dir,
      });
    }
    if (allMarkers.length) {
      allMarkers.sort((a, b) => {
        if (a._ord !== b._ord) return a._ord - b._ord;
        return String(a.time).localeCompare(String(b.time));
      });
      this.candleSeries.setMarkers(allMarkers.map(({ _ord, ...rest }) => rest));
    }

    // 5. 自选水平参考价位线（买区下沿/上沿、突破价、硬止损）
    this.setWatchLines(watchItem);

    // 6. 时间轴联动副图：已在主图创建前预留高度，确保 X 轴与所有可见副图完整展示不裁切
    if (visiblePanes.length) {
      this._renderSubpanes(times, visiblePanes, width, isIntraday);
    }

    // 全量历史较长时默认聚焦最新约 160 根保持 K 线清晰，点「全历史」或向左拖拽/滚轮缩放可无缝回看全部历史
    if (candleData.length > 180) {
      this.focusLogicalRange(candleData.length - 160, candleData.length + 5);
    } else {
      this.fitAll();
    }

    // 7. 顶部十字光标 HUD 实时读数（默认展示最后一根 K 线，光标移出时自动恢复最新一根）
    if (this.lastBars.length) {
      this._updateHud(this.lastBars[this.lastBars.length - 1]);
    }
    this.chart.subscribeCrosshairMove((param) => {
      if (!param || param.time === undefined) {
        if (this.lastBars.length) this._updateHud(this.lastBars[this.lastBars.length - 1]);
        return;
      }
      // 兼容日线 BusinessDay 对象 `{ year, month, day }` 与分钟线 Unix 时间戳字符串两种键形态
      const key = typeof param.time === "object"
        ? `${param.time.year}-${String(param.time.month).padStart(2, "0")}-${String(param.time.day).padStart(2, "0")}`
        : String(param.time);
      const bar = this.barsByTime.get(key);
      if (bar) this._updateHud(bar);
    });

    // 8. 挂载交互画线与尺子同步图层
    if (this.drawingLayer) {
      this.drawingLayer.attach(this.chart, this.candleSeries, this.lastBars, drawingKey);
    }

    // 9. 监听外层容器尺寸变化，动态按剩余高度重算主图与所有副图尺寸
    if (typeof ResizeObserver !== "undefined") {
      this.resizeObserver = new ResizeObserver(() => {
        if (!this.chart || !this.mainEl) return;
        const container = this.mainEl.parentElement || this.mainEl;
        const w = container.clientWidth || this.mainEl.clientWidth;
        const totalH = container.clientHeight || this.mainEl.clientHeight;
        const h = Math.max(200, totalH - this.subCharts.length * 116);
        if (w > 100 && h > 100) {
          this.chart.applyOptions({ width: w, height: h });
          for (const sub of this.subCharts) {
            sub.chart.applyOptions({ width: w, height: 115 });
          }
          if (this.drawingLayer) this.drawingLayer.resize();
        }
      });
      this.resizeObserver.observe(wrapEl);
    }
  }

  /** 将主图与所有联动副图一键缩放到全部已加载历史 K 线范围。 */
  fitAll() {
    if (!this.chart) return;
    this.chart.timeScale().fitContent();
    for (const sub of this.subCharts) {
      try {
        sub.chart.timeScale().fitContent();
      } catch {
        // 忽略空副图缩放异常
      }
    }
  }

  /** 将主图与所有联动副图同步跳转到指定逻辑索引区间 `[from, to]`。 */
  focusLogicalRange(from, to) {
    if (!this.chart) return;
    const range = { from, to };
    this.chart.timeScale().setVisibleLogicalRange(range);
    for (const sub of this.subCharts) {
      try {
        sub.chart.timeScale().setVisibleLogicalRange(range);
      } catch {
        // 忽略空副图范围同步异常
      }
    }
  }

  /**
   * 渲染独立副图区（ATR、ATR_PCT、HV、BBW 或 DSL `pane="sub"` 序列），
   * 并订阅主图逻辑可视区间变化，实现缩放/拖拽时时间轴严格对齐。
   *
   * @param {Array<string|number>} times K 线时间数组
   * @param {Array<object>} panes 副图指标描述数组
   * @param {number} width 与主图一致的画布宽度
   * @param {boolean} isIntraday 是否为盘中分钟周期
   */
  _renderSubpanes(times, panes, width, isIntraday) {
    for (const pane of panes) {
      if (pane.visible === false) continue;
      const wrap = document.createElement("div");
      wrap.className = "subpane-wrapper";
      const lbl = document.createElement("div");
      lbl.className = "subpane-title mono";
      lbl.textContent = pane.label || pane.instance_id || "SUB";
      const canvas = document.createElement("div");
      canvas.className = "subpane-canvas";
      wrap.appendChild(lbl);
      wrap.appendChild(canvas);
      this.subEl.appendChild(wrap);

      const subChart = window.LightweightCharts.createChart(
        canvas,
        baseChartOptions(width, 115, isIntraday)
      );

      const seriesObj = pane.series || {};
      const rawKeys = Array.isArray(seriesObj) ? ["value"] : Object.keys(seriesObj);
      // 柱状图（如 MACD 的 hist 或 L2_FLOW 的 daily_net）优先绘在底层，折线绘在上层
      const isHistKey = (k) => k === "hist" || k === "daily_net";
      const keys = rawKeys.slice().sort((a, b) => (isHistKey(a) ? -1 : isHistKey(b) ? 1 : 0));
      let cIdx = 0;
      let renderedAny = false;
      const pParams = pane.params || {};
      let firstValidTime = null;
      let lastValidTime = null;
      for (const key of keys) {
        const arr = Array.isArray(seriesObj) ? seriesObj : seriesObj[key];
        const { data: pts, count: validCnt } = extractSubpaneSeries(times, arr);
        if (!validCnt) continue;
        renderedAny = true;
        if (firstValidTime === null) {
          for (const pt of pts) {
            if (pt.value !== undefined) {
              firstValidTime = pt.time;
              break;
            }
          }
          for (let j = pts.length - 1; j >= 0; j--) {
            if (pts[j].value !== undefined) {
              lastValidTime = pts[j].time;
              break;
            }
          }
        }
        const isHist = (pane.style && pane.style.kind === "histogram") || isHistKey(key);
        if (isHist) {
          const hs = subChart.addHistogramSeries({ priceLineVisible: false, lastValueVisible: false });
          hs.setData(
            pts.map((pt) =>
              pt.value === undefined
                ? pt
                : {
                    ...pt,
                    color: pt.value >= 0 ? "rgba(239, 83, 80, 0.72)" : "rgba(38, 166, 154, 0.72)",
                  }
            )
          );
          if (key === "daily_net" || key === "hist") {
            hs.createPriceLine({
              price: 0,
              color: "rgba(148, 163, 184, 0.35)",
              lineWidth: 1,
              lineStyle: 2,
              axisLabelVisible: false,
            });
          }
        } else {
          const pStyle = pane.style || {};
          const pColors = pStyle.colors && typeof pStyle.colors === "object" ? pStyle.colors : {};
          const fixedColor =
            key === "dif" || key === "cum_short"
              ? "#f59e0b"
              : key === "dea" || key === "cum_long"
                ? "#38bdf8"
                : null;
          const color = pColors[key] || fixedColor || pStyle.color || OVERLAY_COLORS[(cIdx + 2) % OVERLAY_COLORS.length];
          const lw = Number(pStyle.lineWidth || pStyle.line_width || 1.5);
          const lsVal = resolveLineStyle(pStyle.lineStyle ?? pStyle.line_style, 0);
          cIdx++;
          const lineTitle =
            key === "dif" || key === "dea"
              ? key.toUpperCase()
              : key === "cum_short"
                ? `${pParams.short ?? 5}D%`
                : key === "cum_long"
                  ? `${pParams.long ?? 20}D%`
                  : "";
          const ls = subChart.addLineSeries({
            color,
            lineWidth: Math.max(1, Math.min(4, lw)),
            lineStyle: lsVal,
            priceLineVisible: false,
            title: lineTitle,
          });
          ls.setData(pts);
        }
      }
      if (renderedAny && String(pane.template_id || "").toUpperCase() === "L2_FLOW" && firstValidTime && lastValidTime) {
        lbl.textContent = `${lbl.textContent} · L2覆盖 ${firstValidTime} ~ ${lastValidTime}`;
      }
      if (!renderedAny) {
        if (times.length) {
          const anchor = subChart.addLineSeries({ visible: false, priceLineVisible: false, lastValueVisible: false });
          anchor.setData(times.map((t) => ({ time: t })));
        }
        if (String(pane.template_id || "").toUpperCase() === "L2_FLOW") {
          lbl.textContent = `${lbl.textContent} · 当前标的暂无 L2 历史分区`;
        }
      }
      subChart.timeScale().fitContent();

      // 主图与副图逻辑范围单向跟随同步（借助 _syncingRange 防止重入抖动）
      this.chart.timeScale().subscribeVisibleLogicalRangeChange((range) => {
        if (this._syncingRange || !range) return;
        this._syncingRange = true;
        try {
          subChart.timeScale().setVisibleLogicalRange(range);
        } catch {
          // 忽略空副图范围同步异常
        } finally {
          this._syncingRange = false;
        }
      });

      this.subCharts.push({ chart: subChart, container: wrap });
    }
  }

  /**
   * 增量刷新主图上的自选水平价位线（无需重绘整张 K 线图，便于保存自选参数后实时预览）。
   * 线条样式约定：买区上下沿为蓝色虚线、突破价为琥珀色点线、硬止损为红色实线。
   *
   * @param {object|null} watchItem 自选股配置对象；传入 null 时清空全部水平线
   */
  setWatchLines(watchItem) {
    if (!this.candleSeries) return;
    for (const pl of this.priceLines) {
      try {
        this.candleSeries.removePriceLine(pl);
      } catch {
        // 忽略旧价位线已随 series 销毁产生的异常
      }
    }
    this.priceLines = [];
    if (!watchItem) return;

    const specs = [
      { key: "buy_zone_low", title: "买区下沿", color: "#2962ff", style: 2 },
      { key: "buy_zone_high", title: "买区上沿", color: "#60a5fa", style: 2 },
      { key: "breakout_price", title: "突破价", color: "#f59e0b", style: 1 },
      { key: "stop_loss_price", title: "硬止损", color: "#ef5350", style: 0 },
    ];
    for (const sp of specs) {
      const val = Number(watchItem[sp.key]);
      if (val > 0) {
        const line = this.candleSeries.createPriceLine({
          price: val,
          color: sp.color,
          lineWidth: 1,
          lineStyle: sp.style,
          axisLabelVisible: true,
          title: sp.title,
        });
        this.priceLines.push(line);
      }
    }
  }

  /**
   * 更新顶部 HUD 状态条：同屏展示当前光标所在 K 线的 OHLC、涨跌幅以及
   * 三个严格区分口径的盘面核心字段——AMP（振幅）、TR（名义换手率）、TRF（自由流通换手率）。
   *
   * @param {object} bar 单根 K 线对象
   */
  _updateHud(bar) {
    if (!this.hudEl || !bar) return;
    const pct = Number(bar.pct_chg || 0);
    const cls = pct >= 0 ? "up" : "down";
    const dt = bar.datetime || bar.time || bar.trade_date || "";
    this.hudEl.innerHTML = [
      `<span class="muted">${dt}</span>`,
      `<span>开 <b>${fmtNum(bar.open)}</b></span>`,
      `<span>高 <b class="up">${fmtNum(bar.high)}</b></span>`,
      `<span>低 <b class="down">${fmtNum(bar.low)}</b></span>`,
      `<span>收 <b class="${cls}">${fmtNum(bar.close)}</b></span>`,
      `<span class="${cls}">${pct >= 0 ? "+" : ""}${fmtNum(pct)}%</span>`,
      `<span>AMP(振幅) <b>${fmtNum(bar.amplitude_pct)}%</b></span>`,
      `<span>TR(名义换手) <b>${bar.turnover_rate != null ? fmtNum(bar.turnover_rate, 3) + "%" : "--"}</b></span>`,
      `<span>TRF(自由换手) <b>${bar.turnover_rate_f != null ? fmtNum(bar.turnover_rate_f, 3) + "%" : "--"}</b></span>`,
    ].join("");
  }
}
