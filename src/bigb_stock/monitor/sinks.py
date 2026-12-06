"""盘中监控触发执行出口模块（bigb_stock.monitor.sinks）。

所属层级：盘中实时监控层（``bigb-monitor``，严格零重依赖）。
核心设计：采用“评估与执行解耦”模式，通过 ``ExecutionSink`` 协议抽象告警触发后的动作：
- 一期默认挂载 ``AlertSink``，仅通过通知路由推送强提醒（Bark / 企业微信等），绝不自动下单；
- 二期预留 ``QMTOrderSink``，通过局域网 NUC 极薄桥接接口提交限价买单，并强制默认 ``dry_run=True`` 干跑保护。
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

import httpx

from bigb_stock.core.contracts import AlertMessage, MarketEvent, TradePlan
from bigb_stock.core.notifier import NotificationRouter

if TYPE_CHECKING:
    from bigb_stock.core.config import NucBridgeConfig


@runtime_checkable
class ExecutionSink(Protocol):
    """监控触发执行出口协议：一期仅发强提醒（AlertSink），未来可无缝切换为 QMTOrderSink 自动下单。"""

    def emit(self, alert: AlertMessage, plan: TradePlan | None = None, event: MarketEvent | None = None) -> bool:
        """处理一次评估通过的告警事件。

        参数:
            alert: 评估器产出的标准化告警消息。
            plan: 关联的交易计划快照（系统级运维告警如主备切换时可为 ``None``）。
            event: 触发此次告警的原始行情/外部事件（可选）。

        返回:
            是否成功投递/执行（``True`` 表示至少有一个出口成功）。
        """
        ...


class AlertSink:
    """一期强提醒执行出口：记录已发告警并经由 ``NotificationRouter`` 分发至外部通道。"""

    def __init__(self, router: NotificationRouter) -> None:
        """初始化提醒出口。

        参数:
            router: 多通道通知路由器实例。
        """
        self._router = router
        # 保留内存审计轨迹，便于离线回放与单元测试直接断言触发序列
        self.emitted: list[AlertMessage] = []

    def emit(self, alert: AlertMessage, plan: TradePlan | None = None, event: MarketEvent | None = None) -> bool:
        """记录并分发告警消息，只要任一通知通道送达即返回 ``True``。"""
        self.emitted.append(alert)
        res = self._router.dispatch(alert)
        return any(res.values())


class QMTOrderSink:
    """QMT 自动下单执行出口（预留）：获正式权限后通过 NUC 极薄桥接接口下单，默认干跑保护。"""

    def __init__(self, cfg: NucBridgeConfig, dry_run: bool = True, default_cash_per_order: float = 20_000.0) -> None:
        """初始化 QMT 下单出口。

        参数:
            cfg: Windows NUC 桥接服务连接配置（主机、端口与 Bearer Token）。
            dry_run: 干跑保护开关，默认 ``True``；开启时不发出任何真实委托请求。
            default_cash_per_order: 单笔委托默认预算金额（人民币元）。
        """
        self._cfg = cfg
        self.dry_run = dry_run
        self.default_cash_per_order = default_cash_per_order

    def emit(self, alert: AlertMessage, plan: TradePlan | None = None, event: MarketEvent | None = None) -> bool:
        """仅当告警级别为 ``trigger``、关联有效计划且显式关闭 ``dry_run`` 时，向 NUC 桥接发起限价买单。"""
        # 安全闸门：非买入触发信号（如 info/critical 止损）或处于干跑模式时直接拦截
        if alert.level != "trigger" or plan is None or self.dry_run:
            return False
        # 限价采用计划买区上沿 buy_zone_high，防止盘中滑点追高成交
        payload: dict[str, Any] = {
            "symbol": plan.symbol,
            "side": "buy",
            "budget_yuan": self.default_cash_per_order,
            "limit_price": plan.buy_zone_high,
            "reason": alert.title,
        }
        headers = {"Authorization": f"Bearer {self._cfg.token}"} if self._cfg.token else {}
        resp = httpx.post(
            f"http://{self._cfg.host}:{self._cfg.port}/order",
            json=payload,
            headers=headers,
            timeout=3.0,
        )
        resp.raise_for_status()
        return True
