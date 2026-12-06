"""原生 Gemini 复盘客户端协议与交易计划载荷反序列化模块。

本模块定义盘后复盘流使用的旧版轻量多模态协议 `LLMClient`，提供基于官方 `google-genai`
SDK 的单槽复盘客户端 `GeminiReviewClient`，以及将大模型返回的 JSON 字典规整为强类型
`TradePlan` 对象的 `plan_from_llm_payload`。

架构约定：
- **线程安全客户端级代理隔离**：通过 `http_options["client_args"]={"proxy": ...}` 按客户端实例注入
  `proxy_url`，绝不修改进程全局 `os.environ`，确保并发线程内国内行情源与微信通道直连不受污染；
- **结构化输出约束**：通过 `response_mime_type="application/json"` 与 `response_schema`
  强制模型产出可机器校验的 JSON，再交由 `validate_trade_plan` 数值护栏兜底；
- 新业务推荐优先使用 `review/llm_client.py` 中的 `DualSlotLLMRouter`（支持双槽路由、
  思考强度与 Token 预算审计），本模块保持对 `LLMClient` 协议的向后兼容。
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

from bigb_stock.core.contracts import TradePlan

if TYPE_CHECKING:
    from bigb_stock.core.config import GeminiConfig


@runtime_checkable
class LLMClient(Protocol):
    """盘后复盘流水线依赖的最小多模态结构化生成协议。

    `GeminiReviewClient` 与 `DualSlotLLMRouter` 均实现该协议，便于单测注入桩实现
    或在单槽/双槽架构间无缝切换。
    """

    def generate_plan_json(
        self,
        prompt: str,
        image_path: Path | None,
        schema: dict[str, Any],
    ) -> dict[str, Any]:
        """依据提示词、可选 K 线截图及目标 JSON Schema 生成交易计划原始字典。"""
        ...


class GeminiReviewClient:
    """原生 `google-genai` 多模态客户端（支持严格独立代理隔离与 `response_schema`）。"""

    def __init__(self, cfg: GeminiConfig) -> None:
        """保存 Gemini 配置对象（含模型名、密钥、可选反代 `base_url` 与可选代理 `proxy_url`）。"""
        self._cfg = cfg

    def generate_plan_json(
        self,
        prompt: str,
        image_path: Path | None,
        schema: dict[str, Any],
    ) -> dict[str, Any]:
        """调用原生 Gemini 多模态接口并强制返回符合指定 Schema 的 JSON 字典。

        Args:
            prompt: 由 `build_review_prompt` 组装的盘后复盘 SOP 提示词。
            image_path: 可选的无头渲染 PNG K 线图路径；文件存在时随文本一同送审。
            schema: `TradePlan.json_schema()` 生成的结构化输出约束 Schema。

        Returns:
            解析后的交易计划 JSON 字典。

        Raises:
            RuntimeError: 当 Gemini 未启用、密钥为空或仍为示例占位符（含 `YOUR_`）时抛出。
        """
        if not self._cfg.enabled or not self._cfg.api_key or "YOUR_" in self._cfg.api_key:
            raise RuntimeError("Gemini API 未启用或未配置密钥")

        # 延迟导入可选外部 SDK，确保未启用 Gemini 或轻量容器环境下不影响模块加载
        from google import genai  # type: ignore[import-not-found]
        from google.genai import types  # type: ignore[import-not-found]

        http_options: dict[str, Any] = {"timeout": int(self._cfg.timeout_sec * 1000)}
        if self._cfg.base_url:
            http_options["base_url"] = self._cfg.base_url
        proxy_url = (self._cfg.proxy_url or "").strip()
        if proxy_url:
            # 直接在客户端级配置代理，不修改进程全局 os.environ，保证多线程并发安全
            http_options["client_args"] = {"proxy": proxy_url}

        client = genai.Client(api_key=self._cfg.api_key, http_options=http_options)

        # 组装多模态输入：先文本事实/SOP，再按需附加本地 PNG K 线截图字节流
        contents: list[Any] = [prompt]
        if image_path is not None and image_path.exists():
            contents.append(
                types.Part.from_bytes(
                    data=image_path.read_bytes(),
                    mime_type="image/png",
                )
            )

        # 低温度（0.2）配合 response_schema 抑制发散，降低价位幻觉与格式偏移概率；按需挂载思考强度
        gen_kwargs: dict[str, Any] = {
            "response_mime_type": "application/json",
            "response_schema": schema,
            "temperature": 0.2,
        }
        thinking_kwargs: dict[str, Any] = {}
        if self._cfg.thinking_level:
            thinking_kwargs["thinking_level"] = self._cfg.thinking_level
        if self._cfg.thinking_budget is not None:
            thinking_kwargs["thinking_budget"] = int(self._cfg.thinking_budget)
        if thinking_kwargs:
            gen_kwargs["thinking_config"] = types.ThinkingConfig(**thinking_kwargs)
        resp = client.models.generate_content(
            model=self._cfg.model,
            contents=contents,
            config=types.GenerateContentConfig(**gen_kwargs),
        )
        text = (resp.text or "").strip()
        return json.loads(text)


def plan_from_llm_payload(
    payload: dict[str, Any],
    symbol: str,
    name: str,
    signal_date: str,
    plan_date: str,
    tv_url: str = "",
    chart_path: str = "",
    market: str = "CN_A",
) -> TradePlan:
    """将 LLM 输出的原始 JSON 载荷规整为强类型 `TradePlan` 交易计划契约。

    转换规则：
    - 所有核心价位字段统一四舍五入至 2 位小数以匹配 A 股最小报价单位（0.01 元）；
    - 缺失可选字段使用保守安全默认值填充，并显式标记 `is_fallback=False` 以区分规则兜底计划；
    - 返回结果仍须经 `validate_trade_plan` 数值护栏校验后才允许落盘生效。

    Args:
        payload: LLM 返回的原始 JSON 字典。
        symbol: 统一证券标识。
        name: 标的中文简称。
        signal_date: 信号产生交易日（`YYYYMMDD`）。
        plan_date: 次日执行交易日（`YYYYMMDD`）。
        tv_url: 对应的 TradingView 看盘链接。
        chart_path: 本地无头渲染的 K 线 PNG 文件路径。
        market: 市场标识，默认 `"CN_A"`。

    Returns:
        结构化 `TradePlan` 实例（尚未通过数值护栏校验）。
    """
    return TradePlan(
        market=market,
        symbol=symbol,
        name=name,
        signal_date=signal_date,
        plan_date=plan_date,
        archetype=str(payload.get("archetype", "mid_small_elastic")),
        status="active",
        is_fallback=False,
        open_min_pct=float(payload.get("open_min_pct", -3.0)),
        open_max_pct=float(payload.get("open_max_pct", 5.0)),
        buy_zone_low=round(float(payload.get("buy_zone_low", 0.0)), 2),
        buy_zone_high=round(float(payload.get("buy_zone_high", 0.0)), 2),
        breakout_price=round(float(payload.get("breakout_price", 0.0)), 2),
        stop_loss_price=round(float(payload.get("stop_loss_price", 0.0)), 2),
        target_price=round(float(payload.get("target_price", 0.0)), 2),
        min_intraday_vol_ratio=float(payload.get("min_intraday_vol_ratio", 1.2)),
        require_above_vwap=bool(payload.get("require_above_vwap", True)),
        tv_url=tv_url,
        chart_path=chart_path,
        summary=str(payload.get("summary", "")),
        risk_warnings=[str(x) for x in payload.get("risk_warnings", [])],
        notes=str(payload.get("notes", "")),
    )
