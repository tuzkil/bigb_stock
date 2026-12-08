/**
 * @fileoverview bigb_stock 暗色 Web 终端顶层应用启动器与视图路由控制器。
 *
 * 模块定位：
 *   - 负责编排五大功能视图模块：`terminal`（自选看盘）、`cases`（经典案例对比）、
 *     `sentiment`（短线情绪看板）、`dsl-lab`（安全公式指标实验室）、`system`（系统管理与同步）。
 *   - 协调跨视图联动回调（如：看盘保存案例后刷新案例库、情绪看板点击标的跳回看盘并选中、
 *     系统管理页同步同花顺/批量导入自选后刷新左侧自选列表）。
 *   - 管理全局登录/登出状态机、401 鉴权拦截弹框及首屏静默会话探测。
 *
 * 依赖的 API / DOM 契约：
 *   - 依赖 `api.js`（`health`、`systemStatus`、`login`、`logout`、`onAuthRequired`）。
 *   - 依赖顶栏与登录框 DOM：`#main-nav-tabs`、`.view-panel`、`#view-*`、`#auth-modal`、
 *     `#login-form`、`#login-password`、`#login-device`、`#login-error`、`#btn-auth-toggle`、
 *     `#nav-health-dot`、`#nav-status-text`、`#nav-tier-badge`。
 */
import { api, getToken, onAuthRequired, setToken, showToast } from "./api.js?v=20261208c";
import { CasesView } from "./cases.js?v=20261208c";
import { DslLabView } from "./dsl_lab.js?v=20261208c";
import { SentimentView } from "./sentiment.js?v=20261208c";
import { SystemView } from "./system.js?v=20261208c";
import { TerminalView } from "./terminal.js?v=20261208c";

/**
 * Web 终端主应用根控制器（单例，在 DOMContentLoaded 时实例化并启动）。
 */
class BigBApp {
  /** 初始化五大子视图控制器并连线跨视图联动回调与全局事件。 */
  constructor() {
    this.currentView = "terminal";
    this.authenticated = false;

    this.casesView = new CasesView();
    this.terminalView = new TerminalView({
      // 在看盘页沉淀经典案例后，自动刷新案例库列表保持数据一致
      onCaseSaved: () => this.casesView.loadCases(),
    });
    this.sentimentView = new SentimentView({
      // 在短线情绪表点击任意标的时，无缝切回看盘主视图并加载该股 K 线与画像
      onSelectSymbol: (code, exchange) => {
        this.switchView("terminal");
        this.terminalView.selectSymbol(code, exchange);
      },
    });
    this.dslView = new DslLabView();
    this.systemView = new SystemView({
      // 在系统页完成同花顺同步或 JSON 批量导入后，实时刷新看盘左侧自选栏
      onWatchlistChanged: () => this.terminalView.loadWatchlist(),
    });

    this._bindGlobalEvents();
  }

  /** 绑定全局 401 拦截器、顶栏视图切换标签、登录/退出按钮与登录表单提交。 */
  _bindGlobalEvents() {
    // 任意 API 返回 401 时立即置为未登录态并唤起认证弹框
    onAuthRequired(() => {
      this.authenticated = false;
      this._updateAuthUi();
      this._openLoginModal();
    });

    // 顶部主导航事件委托：根据按钮 data-view 切换对应功能面板
    const navTabs = document.getElementById("main-nav-tabs");
    if (navTabs) {
      navTabs.addEventListener("click", (e) => {
        const btn = e.target.closest("button[data-view]");
        if (!btn) return;
        this.switchView(btn.dataset.view);
      });
    }

    document.getElementById("btn-auth-toggle")?.addEventListener("click", () => {
      if (this.authenticated) {
        this._logout();
      } else {
        this._openLoginModal();
      }
    });

    document.getElementById("login-form")?.addEventListener("submit", (e) => {
      e.preventDefault();
      this._submitLogin();
    });
  }

  /**
   * 切换当前激活的主视图面板，并在已登录状态下按需懒加载对应视图数据。
   * @param {string} viewName 目标视图名（`terminal` | `cases` | `sentiment` | `dsl-lab` | `system`）
   */
  switchView(viewName) {
    this.currentView = viewName;
    document.querySelectorAll("#main-nav-tabs .nav-tab").forEach((b) => {
      b.classList.toggle("active", b.dataset.view === viewName);
    });
    document.querySelectorAll(".view-panel").forEach((p) => {
      p.classList.toggle("active", p.id === `view-${viewName}`);
    });
    // 未完成鉴权前不触发后台受保护接口请求，避免重复弹 401
    if (!this.authenticated) return;
    if (viewName === "cases") this.casesView.loadCases();
    if (viewName === "sentiment") this.sentimentView.load();
    if (viewName === "dsl-lab") this.dslView.loadSaved();
    if (viewName === "system") this.systemView.loadAll();
  }

  /** 打开登录模态框并自动聚焦密码输入框。 */
  _openLoginModal() {
    document.getElementById("auth-modal")?.classList.remove("hidden");
    document.getElementById("login-password")?.focus();
  }

  /** 关闭登录模态框并重置历史错误提示。 */
  _closeLoginModal() {
    document.getElementById("auth-modal")?.classList.add("hidden");
    const errEl = document.getElementById("login-error");
    if (errEl) {
      errEl.textContent = "";
      errEl.classList.add("hidden");
    }
  }

  /** 根据当前登录状态同步顶栏状态指示点、文案与登录/退出按钮。 */
  _updateAuthUi() {
    const dot = document.getElementById("nav-health-dot");
    const txt = document.getElementById("nav-status-text");
    const btn = document.getElementById("btn-auth-toggle");
    if (dot) {
      dot.classList.toggle("ok", this.authenticated);
      dot.classList.toggle("err", !this.authenticated);
    }
    if (txt) txt.textContent = this.authenticated ? "已连接" : "未登录";
    if (btn) btn.textContent = this.authenticated ? "退出" : "登录";
  }

  /** 提交口令登录请求；成功后落盘 JWT 并引导加载业务视图。 */
  async _submitLogin() {
    const pw = document.getElementById("login-password")?.value || "";
    const dev = document.getElementById("login-device")?.value.trim() || "web-terminal";
    const errEl = document.getElementById("login-error");
    try {
      const res = await api.login(pw, dev);
      if (res.access_token) setToken(res.access_token);
      this.authenticated = true;
      this._closeLoginModal();
      this._updateAuthUi();
      showToast("登录成功");
      await this._bootstrapAfterAuth();
    } catch (err) {
      if (errEl) {
        errEl.textContent = err.message || "登录失败";
        errEl.classList.remove("hidden");
      }
    }
  }

  /** 主动登出：通知服务端吊销会话并清理本地令牌，随后重新弹出登录框。 */
  async _logout() {
    try {
      await api.logout();
    } catch {
      // 忽略网络层登出异常，本地仍强制清理令牌确保安全退出
    }
    setToken("");
    this.authenticated = false;
    this._updateAuthUi();
    this._openLoginModal();
  }

  /** 鉴权通过后的业务初始化：先加载主看盘自选与图表，再后台预热系统状态与数据源档位徽标。 */
  async _bootstrapAfterAuth() {
    await this.terminalView.init();
    this.systemView.loadAll();
  }

  /**
   * 应用启动主流程：
   *   1. 探测 `/api/v1/health` 确认后端连通性；
   *   2. 通过 `/api/v1/system/status` 尝试静默复用既有 Cookie 或本地 Bearer JWT；
   *   3. 若会话有效则直接进入主界面，否则清理无效令牌并弹出登录框。
   */
  async start() {
    try {
      const health = await api.health();
      const dot = document.getElementById("nav-health-dot");
      if (dot && health.status === "ok") dot.classList.add("ok");
    } catch {
      showToast("无法连接 bigb-api 后端", true);
    }

    // 尝试静默校验现有会话（HttpOnly Cookie 或 localStorage Bearer JWT）
    try {
      const st = await api.systemStatus();
      this.authenticated = true;
      this._updateAuthUi();
      this._closeLoginModal();
      const badge = document.getElementById("nav-tier-badge");
      if (badge && st.tier) badge.textContent = String(st.tier).toUpperCase();
      await this._bootstrapAfterAuth();
    } catch {
      if (getToken()) setToken("");
      this.authenticated = false;
      this._updateAuthUi();
      this._openLoginModal();
    }
  }
}

// 等待 HTML 文档结构就绪后挂载并启动暗色 Web 终端
window.addEventListener("DOMContentLoaded", () => {
  const app = new BigBApp();
  app.start();
});
