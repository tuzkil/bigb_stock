/**
 * @fileoverview TradingView 风格 K 线交互画线与尺子测量图层（基于同步 Retina Canvas 叠加）。
 *
 * 支持工具：
 *   - `pointer`：默认指针（透传事件给 Lightweight Charts，原生拖拽/缩放 100% 流畅）
 *   - `ruler`：尺子测量（两点拉框实时展示涨跌幅 %、价差元、K 线根数、跨度天数、区间成交量）
 *   - `trend`：两点趋势线
 *   - `ray`：两点射线（向右无限延伸）
 *   - `hline`：全宽水平参考线（右侧带价签）
 *   - `rect`：两点矩形箱体（半透明供需/中枢色带）
 *
 * 核心特性：
 *   - 所有画线均以 `(barTime, price)` 锚定并随图表缩放/平移/窗口变化零延迟重绘；
 *   - 可选 🧲 磁铁吸附（自动贴合最近 K 线的 O/H/L/C 精准价位）；
 *   - 按 `symbol::tf` 自动持久化到 `localStorage`，切股或刷新页面不丢失。
 */

const STORAGE_KEY = "bigb_chart_drawings_v1";

function loadAllDrawings() {
  try {
    const raw = localStorage.getItem(STORAGE_KEY);
    const parsed = raw ? JSON.parse(raw) : {};
    return parsed && typeof parsed === "object" ? parsed : {};
  } catch {
    return {};
  }
}

function saveAllDrawings(map) {
  try {
    localStorage.setItem(STORAGE_KEY, JSON.stringify(map));
  } catch {
    // 忽略隐私模式或配额限制
  }
}

function dashPattern(style) {
  if (style === "dashed") return [6, 4];
  if (style === "dotted") return [2, 3];
  return [];
}

function fmtVol(vol) {
  const n = Number(vol || 0);
  if (!Number.isFinite(n) || n <= 0) return "--";
  if (n >= 1e8) return `${(n / 1e8).toFixed(2)}亿`;
  if (n >= 1e4) return `${(n / 1e4).toFixed(1)}万`;
  return `${Math.round(n)}`;
}

function calcDaysSpan(bar1, bar2) {
  const d1 = String(bar1?.trade_date || "").replace(/-/g, "").slice(0, 8);
  const d2 = String(bar2?.trade_date || "").replace(/-/g, "").slice(0, 8);
  if (d1.length !== 8 || d2.length !== 8) return null;
  const t1 = Date.UTC(Number(d1.slice(0, 4)), Number(d1.slice(4, 6)) - 1, Number(d1.slice(6, 8)));
  const t2 = Date.UTC(Number(d2.slice(0, 4)), Number(d2.slice(4, 6)) - 1, Number(d2.slice(6, 8)));
  return Math.abs(Math.round((t2 - t1) / 86400000));
}

function hexToRgba(hex, alpha) {
  const m = String(hex || "#2962ff").trim().replace("#", "");
  if (m.length === 6) {
    const r = parseInt(m.slice(0, 2), 16);
    const g = parseInt(m.slice(2, 4), 16);
    const b = parseInt(m.slice(4, 6), 16);
    if (!Number.isNaN(r) && !Number.isNaN(g) && !Number.isNaN(b)) {
      return `rgba(${r},${g},${b},${alpha})`;
    }
  }
  return `rgba(41,98,255,${alpha})`;
}

export class ChartDrawingLayer {
  /**
   * @param {HTMLElement} hostEl 主图容器 `#terminal-chart-main`（需为 `position: relative`）
   * @param {object} [opts={}]
   * @param {Function|null} [opts.onToolChange=null] 工具自动回退指针时通知工具栏刷新高亮
   * @param {Function|null} [opts.onStatusChange=null] 画线数量变化回调
   */
  constructor(hostEl, { onToolChange = null, onStatusChange = null } = {}) {
    this.hostEl = hostEl;
    this.onToolChange = onToolChange;
    this.onStatusChange = onStatusChange;
    this.chart = null;
    this.series = null;
    this.bars = [];
    this.timeToIndex = new Map();
    this.storageKey = "";

    this.tool = "pointer"; // pointer | ruler | trend | ray | hline | rect
    this.color = "#f59e0b";
    this.lineWidth = 2;
    this.lineStyle = "solid"; // solid | dashed | dotted
    this.magnet = true;

    this.drawings = [];
    this.draft = null; // 正在绘制的临时图形（含 ruler 预览）
    this.activeRuler = null; // 刚量完保持展示的尺子（再次点击或按 ESC 清除）

    this.canvas = null;
    this.ctx = null;
    this._raf = 0;

    this._onPointerDown = this._handlePointerDown.bind(this);
    this._onPointerMove = this._handlePointerMove.bind(this);
    this._onKeyDown = this._handleKeyDown.bind(this);
    this._onPriceScaleInteract = () => this.scheduleRedraw();

    document.addEventListener("keydown", this._onKeyDown);
  }

  /** 绑定当前 Lightweight Charts 实例与 K 线数据（每次 `chart.render()` 后调用）。 */
  attach(chart, candleSeries, bars, storageKey) {
    this.detach();
    this.chart = chart;
    this.series = candleSeries;
    this.bars = Array.isArray(bars) ? bars : [];
    this.timeToIndex = new Map();
    this.bars.forEach((b, idx) => this.timeToIndex.set(String(b.time), idx));

    if (storageKey && storageKey !== this.storageKey) {
      this.storageKey = storageKey;
      const all = loadAllDrawings();
      this.drawings = Array.isArray(all[storageKey]) ? all[storageKey] : [];
      this.activeRuler = null;
      this.draft = null;
    }

    if (!this.hostEl) return;
    const canvas = document.createElement("canvas");
    canvas.className = "chart-drawing-overlay";
    canvas.style.pointerEvents = this.tool === "pointer" ? "none" : "auto";
    canvas.style.cursor = this.tool === "pointer" ? "default" : "crosshair";
    this.hostEl.appendChild(canvas);
    this.canvas = canvas;
    this.ctx = canvas.getContext("2d");

    canvas.addEventListener("mousedown", this._onPointerDown);
    canvas.addEventListener("mousemove", this._onPointerMove);
    this.hostEl.addEventListener("mousemove", this._onPriceScaleInteract, { passive: true });
    this.hostEl.addEventListener("wheel", this._onPriceScaleInteract, { passive: true });
    this.hostEl.addEventListener("mouseup", this._onPriceScaleInteract, { passive: true });

    chart.timeScale().subscribeVisibleLogicalRangeChange(() => this.scheduleRedraw());
    this.resize();
    this.scheduleRedraw();
    this._notifyStatus();
  }

  /** 卸载旧 Canvas（保留 `drawings` 缓存以便同标的切指标重绘时不丢画线）。 */
  detach() {
    if (this._raf) {
      cancelAnimationFrame(this._raf);
      this._raf = 0;
    }
    if (this.canvas) {
      this.canvas.removeEventListener("mousedown", this._onPointerDown);
      this.canvas.removeEventListener("mousemove", this._onPointerMove);
      this.canvas.remove();
      this.canvas = null;
      this.ctx = null;
    }
    if (this.hostEl) {
      this.hostEl.removeEventListener("mousemove", this._onPriceScaleInteract);
      this.hostEl.removeEventListener("wheel", this._onPriceScaleInteract);
      this.hostEl.removeEventListener("mouseup", this._onPriceScaleInteract);
    }
    this.chart = null;
    this.series = null;
  }

  setTool(tool) {
    this.tool = tool || "pointer";
    this.draft = null;
    if (this.tool !== "ruler") this.activeRuler = null;
    if (this.canvas) {
      this.canvas.style.pointerEvents = this.tool === "pointer" ? "none" : "auto";
      this.canvas.style.cursor = this.tool === "pointer" ? "default" : "crosshair";
    }
    if (this.onToolChange) this.onToolChange(this.tool);
    this.scheduleRedraw();
  }

  setStyle({ color, lineWidth, lineStyle, magnet } = {}) {
    if (color) this.color = color;
    if (lineWidth) this.lineWidth = Math.max(1, Math.min(5, Number(lineWidth)));
    if (lineStyle) this.lineStyle = lineStyle;
    if (typeof magnet === "boolean") this.magnet = magnet;
    this.scheduleRedraw();
  }

  undo() {
    if (this.draft) {
      this.draft = null;
    } else if (this.activeRuler) {
      this.activeRuler = null;
    } else if (this.drawings.length) {
      this.drawings.pop();
      this._persist();
    }
    this._notifyStatus();
    this.scheduleRedraw();
  }

  clearCurrent() {
    this.drawings = [];
    this.draft = null;
    this.activeRuler = null;
    this._persist();
    this._notifyStatus();
    this.scheduleRedraw();
  }

  resize() {
    if (!this.canvas || !this.hostEl) return;
    const w = this.hostEl.clientWidth;
    const h = this.hostEl.clientHeight;
    if (w <= 0 || h <= 0) return;
    const dpr = Math.min(window.devicePixelRatio || 1, 2);
    this.canvas.width = Math.round(w * dpr);
    this.canvas.height = Math.round(h * dpr);
    this.canvas.style.width = `${w}px`;
    this.canvas.style.height = `${h}px`;
    if (this.ctx) this.ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    this.scheduleRedraw();
  }

  scheduleRedraw() {
    if (this._raf) return;
    this._raf = requestAnimationFrame(() => {
      this._raf = 0;
      this.redraw();
    });
  }

  _persist() {
    if (!this.storageKey) return;
    const all = loadAllDrawings();
    if (this.drawings.length) {
      all[this.storageKey] = this.drawings;
    } else {
      delete all[this.storageKey];
    }
    saveAllDrawings(all);
  }

  _notifyStatus() {
    if (this.onStatusChange) this.onStatusChange(this.drawings.length);
  }

  /** 将鼠标像素坐标转为 `(barIndex, time, price)` 数据锚点（支持磁铁吸附最近 OHLC）。 */
  _pixelToAnchor(x, y) {
    if (!this.chart || !this.series || !this.bars.length) return null;
    const logical = this.chart.timeScale().coordinateToLogical(x);
    let price = this.series.coordinateToPrice(y);
    if (logical === null || price === null || !Number.isFinite(price)) return null;

    const rawIdx = Math.round(logical);
    const clampedIdx = Math.max(0, Math.min(this.bars.length - 1, rawIdx));
    const bar = this.bars[clampedIdx];

    if (this.magnet && bar && Math.abs(logical - clampedIdx) <= 1.2) {
      const candidates = [Number(bar.open), Number(bar.high), Number(bar.low), Number(bar.close)].filter(Number.isFinite);
      let bestPrice = price;
      let bestDist = 18; // 像素阈值内触发吸附
      for (const cand of candidates) {
        const cy = this.series.priceToCoordinate(cand);
        if (cy !== null && Math.abs(cy - y) < bestDist) {
          bestDist = Math.abs(cy - y);
          bestPrice = cand;
        }
      }
      price = bestPrice;
    }

    return {
      idx: clampedIdx,
      time: bar ? String(bar.time) : null,
      price: Number(price.toFixed(4)),
    };
  }

  /** 将数据锚点还原为当前画布像素坐标 `{ x, y, idx }`。 */
  _anchorToPixel(anchor) {
    if (!anchor || !this.chart || !this.series || !this.bars.length) return null;
    let idx = anchor.time !== null && anchor.time !== undefined ? this.timeToIndex.get(String(anchor.time)) : undefined;
    if (idx === undefined) {
      if (Number.isInteger(anchor.idx) && anchor.idx >= 0 && anchor.idx < this.bars.length) {
        idx = anchor.idx;
      } else {
        return null;
      }
    }
    const x = this.chart.timeScale().logicalToCoordinate(idx);
    const y = this.series.priceToCoordinate(Number(anchor.price));
    if (x === null || y === null || !Number.isFinite(x) || !Number.isFinite(y)) return null;
    return { x, y, idx };
  }

  _handlePointerDown(e) {
    if (this.tool === "pointer" || e.button !== 0 || !this.canvas) return;
    e.preventDefault();
    const rect = this.canvas.getBoundingClientRect();
    const pt = this._pixelToAnchor(e.clientX - rect.left, e.clientY - rect.top);
    if (!pt) return;

    if (this.tool === "hline") {
      this.drawings.push({
        id: `d_${Date.now().toString(36)}`,
        type: "hline",
        color: this.color,
        lineWidth: this.lineWidth,
        lineStyle: this.lineStyle,
        p1: pt,
      });
      this._persist();
      this._notifyStatus();
      this.setTool("pointer");
      return;
    }

    if (this.tool === "ruler" && this.activeRuler && !this.draft) {
      this.activeRuler = null;
    }

    if (!this.draft) {
      this.draft = {
        id: `d_${Date.now().toString(36)}`,
        type: this.tool,
        color: this.tool === "ruler" ? "#2962ff" : this.color,
        lineWidth: this.lineWidth,
        lineStyle: this.lineStyle,
        p1: pt,
        p2: pt,
      };
      this.scheduleRedraw();
      return;
    }

    // 第 2 次点击：确认终点
    this.draft.p2 = pt;
    if (this.tool === "ruler") {
      this.activeRuler = this.draft;
      this.draft = null;
      this.scheduleRedraw();
      return;
    }

    this.drawings.push(this.draft);
    this.draft = null;
    this._persist();
    this._notifyStatus();
    this.setTool("pointer");
  }

  _handlePointerMove(e) {
    if (!this.draft || !this.canvas) return;
    const rect = this.canvas.getBoundingClientRect();
    const pt = this._pixelToAnchor(e.clientX - rect.left, e.clientY - rect.top);
    if (!pt) return;
    this.draft.p2 = pt;
    this.scheduleRedraw();
  }

  _handleKeyDown(e) {
    if (e.key === "Escape") {
      if (this.draft || this.activeRuler || this.tool !== "pointer") {
        this.draft = null;
        this.activeRuler = null;
        this.setTool("pointer");
      }
    } else if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "z" && this.hostEl?.offsetParent) {
      // 仅在非输入框焦点时响应画线撤销
      const tag = (document.activeElement?.tagName || "").toLowerCase();
      if (tag !== "input" && tag !== "textarea" && this.drawings.length) {
        e.preventDefault();
        this.undo();
      }
    }
  }

  redraw() {
    if (!this.ctx || !this.canvas || !this.hostEl) return;
    const w = this.hostEl.clientWidth;
    const h = this.hostEl.clientHeight;
    const ctx = this.ctx;
    ctx.clearRect(0, 0, w, h);

    // 保留右侧价格轴宽度（避免画线盖住价格刻度文字）
    const plotRight = Math.max(40, w - 62);
    const plotBottom = Math.max(40, h - 26);

    ctx.save();
    ctx.beginPath();
    ctx.rect(0, 0, plotRight, plotBottom);
    ctx.clip();

    for (const d of this.drawings) {
      this._drawItem(ctx, d, plotRight, false);
    }
    if (this.draft) {
      this._drawItem(ctx, this.draft, plotRight, true);
    }
    if (this.activeRuler) {
      this._drawRuler(ctx, this.activeRuler, plotRight, plotBottom);
    }

    ctx.restore();
  }

  _drawItem(ctx, d, plotRight, isDraft) {
    if (d.type === "ruler") {
      this._drawRuler(ctx, d, plotRight, Math.max(40, (this.hostEl?.clientHeight || 300) - 26));
      return;
    }
    const a1 = this._anchorToPixel(d.p1);
    if (!a1) return;

    ctx.save();
    ctx.strokeStyle = d.color || "#f59e0b";
    ctx.lineWidth = Number(d.lineWidth || 2);
    ctx.setLineDash(dashPattern(d.lineStyle));
    if (isDraft) ctx.globalAlpha = 0.85;

    if (d.type === "hline") {
      ctx.beginPath();
      ctx.moveTo(0, a1.y);
      ctx.lineTo(plotRight, a1.y);
      ctx.stroke();

      // 右侧价签
      const tag = Number(d.p1.price).toFixed(2);
      ctx.setLineDash([]);
      ctx.font = "11px ui-monospace, SFMono-Regular, Menlo, monospace";
      const tw = ctx.measureText(tag).width + 10;
      ctx.fillStyle = d.color || "#f59e0b";
      ctx.fillRect(plotRight - tw - 4, a1.y - 9, tw, 18);
      ctx.fillStyle = "#0b0e14";
      ctx.fillText(tag, plotRight - tw + 1, a1.y + 4);
      ctx.restore();
      return;
    }

    const a2 = this._anchorToPixel(d.p2);
    if (!a2) {
      ctx.restore();
      return;
    }

    if (d.type === "trend") {
      ctx.beginPath();
      ctx.moveTo(a1.x, a1.y);
      ctx.lineTo(a2.x, a2.y);
      ctx.stroke();
      this._drawHandle(ctx, a1.x, a1.y, d.color);
      this._drawHandle(ctx, a2.x, a2.y, d.color);
    } else if (d.type === "ray") {
      const dx = a2.x - a1.x;
      const dy = a2.y - a1.y;
      let ex = a2.x;
      let ey = a2.y;
      if (Math.abs(dx) > 0.5) {
        const targetX = dx > 0 ? plotRight + 20 : -20;
        const t = (targetX - a1.x) / dx;
        ex = targetX;
        ey = a1.y + dy * t;
      }
      ctx.beginPath();
      ctx.moveTo(a1.x, a1.y);
      ctx.lineTo(ex, ey);
      ctx.stroke();
      this._drawHandle(ctx, a1.x, a1.y, d.color);
      this._drawHandle(ctx, a2.x, a2.y, d.color);
    } else if (d.type === "rect") {
      const rx = Math.min(a1.x, a2.x);
      const ry = Math.min(a1.y, a2.y);
      const rw = Math.abs(a2.x - a1.x);
      const rh = Math.abs(a2.y - a1.y);
      ctx.fillStyle = hexToRgba(d.color, 0.16);
      ctx.fillRect(rx, ry, rw, rh);
      ctx.strokeRect(rx, ry, rw, rh);
      this._drawHandle(ctx, a1.x, a1.y, d.color);
      this._drawHandle(ctx, a2.x, a2.y, d.color);
    }
    ctx.restore();
  }

  _drawHandle(ctx, x, y, color) {
    ctx.save();
    ctx.setLineDash([]);
    ctx.beginPath();
    ctx.arc(x, y, 3.5, 0, Math.PI * 2);
    ctx.fillStyle = "#131722";
    ctx.fill();
    ctx.lineWidth = 1.5;
    ctx.strokeStyle = color || "#f59e0b";
    ctx.stroke();
    ctx.restore();
  }

  /** 绘制 TradingView 风格尺子测量框（A 股红涨绿跌）与悬浮数据卡片。 */
  _drawRuler(ctx, d, plotRight, plotBottom) {
    const a1 = this._anchorToPixel(d.p1);
    const a2 = this._anchorToPixel(d.p2);
    if (!a1 || !a2) return;

    const p1 = Number(d.p1.price);
    const p2 = Number(d.p2.price);
    const diff = p2 - p1;
    const pct = p1 > 0 ? (diff / p1) * 100 : 0;
    const isUp = diff >= 0;
    // A 股红涨绿跌
    const accent = isUp ? "#ef5350" : "#26a69a";
    const fill = isUp ? "rgba(239, 83, 80, 0.16)" : "rgba(38, 166, 154, 0.16)";

    const rx = Math.min(a1.x, a2.x);
    const ry = Math.min(a1.y, a2.y);
    const rw = Math.abs(a2.x - a1.x);
    const rh = Math.abs(a2.y - a1.y);

    ctx.save();
    ctx.fillStyle = fill;
    ctx.fillRect(rx, ry, rw, rh);
    ctx.strokeStyle = accent;
    ctx.lineWidth = 1.2;
    ctx.setLineDash([4, 3]);
    ctx.strokeRect(rx, ry, rw, rh);

    // 十字中心引导线
    ctx.beginPath();
    ctx.moveTo(a1.x, (a1.y + a2.y) / 2);
    ctx.lineTo(a2.x, (a1.y + a2.y) / 2);
    ctx.moveTo((a1.x + a2.x) / 2, a1.y);
    ctx.lineTo((a1.x + a2.x) / 2, a2.y);
    ctx.stroke();

    // 统计区间根数、天数与成交量
    const iMin = Math.min(a1.idx, a2.idx);
    const iMax = Math.max(a1.idx, a2.idx);
    const barCount = Math.abs(iMax - iMin) + 1;
    const days = calcDaysSpan(this.bars[iMin], this.bars[iMax]);
    let volSum = 0;
    for (let i = iMin; i <= iMax; i++) {
      volSum += Number(this.bars[i]?.vol || 0);
    }

    const sign = diff >= 0 ? "+" : "";
    const line1 = `${sign}${diff.toFixed(2)} (${sign}${pct.toFixed(2)}%)`;
    const line2 = `${barCount} 根 K 线${days !== null ? ` · ${days} 天` : ""} · 量 ${fmtVol(volSum)}`;

    ctx.setLineDash([]);
    ctx.font = "bold 11.5px ui-monospace, SFMono-Regular, Menlo, monospace";
    const w1 = ctx.measureText(line1).width;
    ctx.font = "11px ui-monospace, SFMono-Regular, Menlo, monospace";
    const w2 = ctx.measureText(line2).width;
    const boxW = Math.max(w1, w2) + 20;
    const boxH = 42;
    let bx = (a1.x + a2.x) / 2 - boxW / 2;
    let by = isUp ? ry - boxH - 8 : ry + rh + 8;
    bx = Math.max(6, Math.min(plotRight - boxW - 6, bx));
    if (by < 6) by = Math.min(plotBottom - boxH - 6, ry + rh + 8);
    if (by + boxH > plotBottom - 4) by = Math.max(6, ry - boxH - 8);

    // 卡片背景
    ctx.fillStyle = "rgba(19, 23, 34, 0.94)";
    ctx.strokeStyle = accent;
    ctx.lineWidth = 1.2;
    ctx.beginPath();
    ctx.roundRect(bx, by, boxW, boxH, 6);
    ctx.fill();
    ctx.stroke();

    ctx.fillStyle = accent;
    ctx.font = "bold 11.5px ui-monospace, SFMono-Regular, Menlo, monospace";
    ctx.fillText(line1, bx + 10, by + 17);
    ctx.fillStyle = "#d1d4dc";
    ctx.font = "11px ui-monospace, SFMono-Regular, Menlo, monospace";
    ctx.fillText(line2, bx + 10, by + 34);
    ctx.restore();
  }
}
