"""全局测试隔离固件：防止任何单元测试意外读写宿主机的真实 BIGB_HOME 与 secrets.env。"""

from __future__ import annotations

from pathlib import Path

import pytest


@pytest.fixture(autouse=True)
def _isolate_bigb_home_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """将进程级 BIGB_HOME 指向独立临时目录并清除宿主机密钥路径，保证测试在任意环境/CI 可复现。"""
    isolated_home = tmp_path / "_isolated_bigb_home"
    monkeypatch.setenv("BIGB_HOME", str(isolated_home))
    monkeypatch.delenv("BIGB_SECRETS_FILE", raising=False)
