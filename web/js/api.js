/**
 * @fileoverview bigb_stock 暗色 Web 终端前端统一 HTTP 网关客户端与通用工具集。
 *
 * 模块定位：
 *   - 封装对 `bigb-api`（`/api/v1/*`）的全部 REST 调用契约，覆盖鉴权会话、行情 K 线、
 *     多实例指标与安全 DSL、自选股 CRUD 与导入导出、经典案例库、AI 复盘/Wind 扫雷、
 *     短线情绪数据集，以及微信 iLink / 同花顺云端自选通道管理。
 *   - 统一处理双模式鉴权（浏览器 HttpOnly Cookie + 本地存储 Bearer JWT）及 401 失效拦截。
 *   - 提供跨视图复用的 XSS HTML 转义、A 股联合键 `(code, exchange)` 规范化解析与 Toast 提示。
 *
 * 依赖的 DOM 契约：
 *   - `#toast`：全局底部浮层消息提示容器（使用 `.hidden` 控制显隐）。
 */

/** localStorage 中缓存访问令牌的键名（带版本后缀便于未来无缝轮换） */
const TOKEN_KEY = "bigb_access_token_v1";

/** 全局 401 未鉴权回调钩子，由 BigBApp 注册用于弹出登录模态框 */
let authRequiredHandler = null;

/**
 * 注册 401 鉴权失效全局拦截处理器。
 * @param {Function} fn 当后端返回 HTTP 401 时触发的回调函数
 */
export function onAuthRequired(fn) {
  authRequiredHandler = fn;
}

/**
 * 从 localStorage 安全读取已缓存的 Bearer JWT（隐私模式或受限环境自动降级为空串）。
 * @returns {string} 当前缓存令牌，缺失时返回空字符串
 */
export function getToken() {
  try {
    return localStorage.getItem(TOKEN_KEY) || "";
  } catch {
    return "";
  }
}

/**
 * 写入或清除本地缓存的 Bearer JWT。
 * @param {string} token 新令牌；传入空值时执行清理
 */
export function setToken(token) {
  try {
    if (token) {
      localStorage.setItem(TOKEN_KEY, token);
    } else {
      localStorage.removeItem(TOKEN_KEY);
    }
  } catch {
    // 忽略浏览器隐私模式或存储配额受限引发的异常，后端仍可通过 HttpOnly Cookie 维持会话
  }
}

/**
 * 统一发送 `bigb-api` 请求，处理鉴权头注入、JSON 序列化、401 拦截与错误结构化包装。
 *
 * @param {string} path 相对 API 路径（例如 `/api/v1/watchlist`）
 * @param {object} [options={}] 请求配置项（method、headers、body、skipAuthPrompt、rawResponse）
 * @returns {Promise<any>} 默认返回解析后的 JSON 对象；`rawResponse=true` 时返回原始 Response（用于二进制 PNG 下载）
 */
export async function apiRequest(path, options = {}) {
  const headers = { ...(options.headers || {}) };
  // 若本地持有 JWT 且调用方未显式覆写 Authorization，则自动附加 Bearer 令牌
  const token = getToken();
  if (token && !headers.Authorization) {
    headers.Authorization = `Bearer ${token}`;
  }
  // 普通 JS 对象自动序列化为 JSON，FormData 等二进制载体保持原样透传
  let body = options.body;
  if (body !== undefined && body !== null && typeof body === "object" && !(body instanceof FormData)) {
    headers["Content-Type"] = "application/json";
    body = JSON.stringify(body);
  }

  // 显式携带 credentials:"include" 并禁用 HTTP 缓存，防止 Safari 复用到旧 K 线或旧配置
  const resp = await fetch(path, {
    method: options.method || "GET",
    headers,
    body,
    credentials: "include",
    cache: "no-store",
  });

  // 鉴权拦截：遇到 401 且非登录/健康探测等免弹窗请求时，清空过期令牌并唤起登录框
  if (resp.status === 401 && !options.skipAuthPrompt) {
    setToken("");
    if (authRequiredHandler) authRequiredHandler();
  }

  // 二进制响应直通分支（如高清暗色 PNG K 线图导出）
  if (options.rawResponse) {
    if (!resp.ok) {
      throw new Error(`HTTP ${resp.status}`);
    }
    return resp;
  }

  // 兼容非 JSON 文本错误体（如反代网关 502 HTML），避免 JSON.parse 掩盖真实 HTTP 状态码
  const text = await resp.text();
  let data = null;
  try {
    data = text ? JSON.parse(text) : {};
  } catch {
    data = { detail: text };
  }

  if (!resp.ok) {
    const msg = (data && (data.detail || data.error)) || `HTTP ${resp.status}`;
    const err = new Error(typeof msg === "string" ? msg : JSON.stringify(msg));
    err.status = resp.status;
    err.payload = data;
    throw err;
  }
  return data;
}

/**
 * `bigb-api` 全量业务端点客户端集合，按后端路由领域分组封装。
 */
export const api = {
  // ---- 健康检查与会话鉴权 ----
  health: () => apiRequest("/api/v1/health", { skipAuthPrompt: true }),
  login: (password, deviceLabel = "web-terminal") =>
    apiRequest("/api/v1/auth/login", {
      method: "POST",
      body: { password, device_label: deviceLabel },
      skipAuthPrompt: true,
    }),
  logout: () => apiRequest("/api/v1/auth/logout", { method: "POST" }),

  // ---- 系统状态、插件与双槽位 LLM 模型发现 ----
  systemStatus: () => apiRequest("/api/v1/system/status"),
  systemPlugins: (checkHealth = false) =>
    apiRequest(`/api/v1/system/plugins?check_health=${checkHealth ? "true" : "false"}`),
  llmModels: (slot = "all") => apiRequest(`/api/v1/llm/models?slot=${encodeURIComponent(slot)}`),
  updateLlmConfig: (payload) => apiRequest("/api/v1/llm/config", { method: "POST", body: payload }),

  // ---- 股票维表检索与标的画像 ----
  searchStocks: (q, limit = 20) =>
    apiRequest(`/api/v1/stocks/search?q=${encodeURIComponent(q)}&limit=${limit}`),
  stockProfile: (exchange, code) =>
    apiRequest(`/api/v1/stocks/${encodeURIComponent(exchange)}/${encodeURIComponent(code)}/profile`),

  // ---- 全颗粒度重采样 K 线与服务端暗色 PNG 出图 ----
  getBars: (exchange, code, { tf = "1D", adj = "qfq", limit = 0, asOfDate = null } = {}) => {
    const qs = new URLSearchParams({ tf, adj, limit: String(limit) });
    if (asOfDate) qs.set("as_of_date", asOfDate);
    return apiRequest(`/api/v1/bars/${encodeURIComponent(exchange)}/${encodeURIComponent(code)}?${qs}`);
  },
  downloadChartPng: (exchange, code, { tf = "1D", adj = "qfq", preset = "default", limit = 120 } = {}) => {
    const qs = new URLSearchParams({ tf, adj, preset, limit: String(limit) });
    return apiRequest(
      `/api/v1/bars/${encodeURIComponent(exchange)}/${encodeURIComponent(code)}/chart.png?${qs}`,
      { rawResponse: true }
    );
  },

  // ---- 自选股管理、原子导出（manual_watch.json）与零写入导入预览 ----
  listWatchlist: (groupName = "") => {
    const qs = groupName ? `?group_name=${encodeURIComponent(groupName)}` : "";
    return apiRequest(`/api/v1/watchlist${qs}`);
  },
  upsertWatch: (payload) => apiRequest("/api/v1/watchlist", { method: "POST", body: payload }),
  patchWatch: (exchange, code, payload) =>
    apiRequest(`/api/v1/watchlist/${encodeURIComponent(exchange)}/${encodeURIComponent(code)}`, {
      method: "PATCH",
      body: payload,
    }),
  deleteWatch: (exchange, code) =>
    apiRequest(`/api/v1/watchlist/${encodeURIComponent(exchange)}/${encodeURIComponent(code)}`, {
      method: "DELETE",
    }),
  exportWatchlist: () => apiRequest("/api/v1/watchlist/export", { method: "POST" }),
  importPreviewWatchlist: (items) =>
    apiRequest("/api/v1/watchlist/import-preview", { method: "POST", body: { items } }),

  // ---- 图表多实例指标预设 ----
  listPresets: () => apiRequest("/api/v1/chart-presets"),
  upsertPreset: (payload) => apiRequest("/api/v1/chart-presets", { method: "POST", body: payload }),
  deletePreset: (nameOrId) =>
    apiRequest(`/api/v1/chart-presets/${encodeURIComponent(nameOrId)}`, { method: "DELETE" }),

  // ---- 多实例内置指标运算、受限安全公式 DSL 求值/AI 转译与自定义指标持久化 ----
  runIndicators: (payload) => apiRequest("/api/v1/indicators/run", { method: "POST", body: payload }),
  runDsl: (payload) => apiRequest("/api/v1/indicators/dsl/run", { method: "POST", body: payload }),
  translateDsl: (payload) => apiRequest("/api/v1/indicators/dsl/translate", { method: "POST", body: payload }),
  listCustomIndicators: () => apiRequest("/api/v1/indicators/custom"),
  upsertCustomIndicator: (payload) =>
    apiRequest("/api/v1/indicators/custom", { method: "POST", body: payload }),
  deleteCustomIndicator: (nameOrId) =>
    apiRequest(`/api/v1/indicators/custom/${encodeURIComponent(nameOrId)}`, { method: "DELETE" }),

  // ---- 经典案例库沉淀、客观特征相似匹配与双图差异对比 ----
  listCases: (params = {}) => {
    const qs = new URLSearchParams();
    Object.entries(params).forEach(([k, v]) => {
      if (v !== undefined && v !== null && v !== "") qs.set(k, String(v));
    });
    const suffix = qs.toString() ? `?${qs}` : "";
    return apiRequest(`/api/v1/cases${suffix}`);
  },
  createCase: (payload) => apiRequest("/api/v1/cases", { method: "POST", body: payload }),
  matchSimilarCases: (payload) => apiRequest("/api/v1/cases/match-similar", { method: "POST", body: payload }),
  compareCase: (payload) => apiRequest("/api/v1/cases/compare", { method: "POST", body: payload }),

  // ---- 复盘 Skill、两段隔离 AI 复盘与显式触发 Wind 情报扫雷 ----
  listSkills: (mode = "") => {
    const qs = mode ? `?mode=${encodeURIComponent(mode)}` : "";
    return apiRequest(`/api/v1/skills${qs}`);
  },
  aiReview: (exchange, code, payload) =>
    apiRequest(`/api/v1/ai/review/${encodeURIComponent(exchange)}/${encodeURIComponent(code)}`, {
      method: "POST",
      body: payload,
    }),
  windCheck: (payload) => apiRequest("/api/v1/ai/wind-check", { method: "POST", body: payload }),

  // ---- 行情湖只读数据集查询（供情绪看板拉取连板天梯/炸板/题材/龙虎榜） ----
  getDataset: (name, date = "") => {
    const qs = date ? `?date=${encodeURIComponent(date)}` : "";
    return apiRequest(`/api/v1/datasets/${encodeURIComponent(name)}${qs}`);
  },

  // ---- 微信官方 ClawBot iLink 通道绑定与扫码状态轮询 ----
  wechatStatus: () => apiRequest("/api/v1/channels/wechat/status"),
  wechatQrcode: () => apiRequest("/api/v1/channels/wechat/qrcode", { method: "POST", body: {} }),
  wechatPoll: (qrcode) =>
    apiRequest("/api/v1/channels/wechat/qrcode/poll", { method: "POST", body: { qrcode } }),

  // ---- 同花顺云端自选股只读同步与加密 Cookie 托管 ----
  thsStatus: () => apiRequest("/api/v1/channels/ths/status"),
  thsSaveCookie: (cookie) =>
    apiRequest("/api/v1/channels/ths/cookie", { method: "POST", body: { cookie } }),
  thsSync: () => apiRequest("/api/v1/channels/ths/sync", { method: "POST" }),
};

/**
 * 对插入 `innerHTML` 的动态文本执行基础 HTML 实体转义，防范 XSS 注入。
 * @param {any} val 待转义的任意值
 * @returns {string} 转义后的安全字符串
 */
export function escHtml(val) {
  return String(val ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&#39;");
}

/**
 * 将用户输入的代码字符串标准化为项目统一联合键 `{ code, exchange, full_code }`。
 * 支持 `000001.SZ`、`SZ000001`、`SZ.000001` 以及纯 6 位代码（按 A 股号段规则自动推断交易所）。
 *
 * @param {string} raw 原始代码输入
 * @returns {{code: string, exchange: string, full_code: string} | null} 规范化结果；格式非法时返回 null
 */
export function parseSymbol(raw) {
  const s = String(raw || "").trim().toUpperCase();
  if (!s) return null;
  // 标准后缀写法：000001.SZ / 600519.SH / 430047.BJ
  let m = s.match(/^(\d{6})\.(SH|SZ|BJ)$/);
  if (m) return { code: m[1], exchange: m[2], full_code: `${m[1]}.${m[2]}` };
  // 前缀写法：SZ000001 或 SZ.000001
  m = s.match(/^(SH|SZ|BJ)\.?(\d{6})$/);
  if (m) return { code: m[2], exchange: m[1], full_code: `${m[2]}.${m[1]}` };
  // 纯 6 位数字：依据沪深北号段兜底推导交易所（与后端 SymbolNormalizer 约定一致）
  m = s.match(/^(\d{6})$/);
  if (m) {
    const code = m[1];
    let exchange = "SZ";
    if (code.startsWith("6") || code.startsWith("5") || code.startsWith("9")) {
      exchange = "SH";
    } else if (code.startsWith("4") || code.startsWith("8") || code.startsWith("92")) {
      exchange = "BJ";
    }
    return { code, exchange, full_code: `${code}.${exchange}` };
  }
  return null;
}

/** 全局 Toast 自动隐藏定时器句柄（避免连续提示时被上一次定时提前关闭） */
let toastTimer = null;

/**
 * 在页面固定 `#toast` 浮层展示短暂通知消息。
 * @param {string} message 展示文案
 * @param {boolean} [isError=false] 是否以错误态红框高亮
 */
export function showToast(message, isError = false) {
  const el = document.getElementById("toast");
  if (!el) return;
  el.textContent = String(message || "");
  el.style.borderColor = isError ? "#ef5350" : "#2962ff";
  el.classList.remove("hidden");
  if (toastTimer) clearTimeout(toastTimer);
  toastTimer = setTimeout(() => el.classList.add("hidden"), 3200);
}
