-- bigb_stock M4+M7 migration: LLM tool audit log (Spec 7.7) + default dual-Bollinger chart preset

CREATE TABLE IF NOT EXISTS llm_tool_audit_log (
    id BIGSERIAL PRIMARY KEY,
    session_id VARCHAR(128) NOT NULL DEFAULT '',
    channel VARCHAR(32) NOT NULL DEFAULT 'wechat',
    user_id VARCHAR(128) NOT NULL DEFAULT '',
    trade_date CHAR(8) NOT NULL CHECK (trade_date ~ '^[0-9]{8}$'),
    tool_name VARCHAR(64) NOT NULL,
    args_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    result_summary TEXT NOT NULL DEFAULT '',
    ok BOOLEAN NOT NULL DEFAULT TRUE,
    error TEXT NOT NULL DEFAULT '',
    latency_ms INTEGER NOT NULL DEFAULT 0 CHECK (latency_ms >= 0),
    provider VARCHAR(32) NOT NULL DEFAULT '',
    model VARCHAR(128) NOT NULL DEFAULT '',
    prompt_tokens INTEGER NOT NULL DEFAULT 0 CHECK (prompt_tokens >= 0),
    completion_tokens INTEGER NOT NULL DEFAULT 0 CHECK (completion_tokens >= 0),
    total_tokens INTEGER NOT NULL DEFAULT 0 CHECK (total_tokens >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_llm_tool_audit_date
    ON llm_tool_audit_log (trade_date DESC, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_llm_tool_audit_user
    ON llm_tool_audit_log (user_id, created_at DESC);

INSERT INTO chart_presets (name, is_default, timeframe, instances)
VALUES (
    'default_dual_boll',
    TRUE,
    '1D',
    '[
        {"instance_id": "boll_20_1", "template_id": "BOLL", "params": {"length": 20, "mult": 1.0}, "style": {"color": "#2962ff", "line_style": "--", "fill_alpha": 0.08}, "visible": true, "pane": "main"},
        {"instance_id": "boll_20_2", "template_id": "BOLL", "params": {"length": 20, "mult": 2.0}, "style": {"color": "#ff9800", "line_style": "-", "fill_alpha": 0.05}, "visible": true, "pane": "main"},
        {"instance_id": "ma_5", "template_id": "MA", "params": {"length": 5}, "style": {"color": "#ffd54f", "line_width": 1.1}, "visible": true, "pane": "main"},
        {"instance_id": "ema_20", "template_id": "EMA", "params": {"length": 20}, "style": {"color": "#ab47bc", "line_width": 1.3}, "visible": true, "pane": "main"},
        {"instance_id": "atr_pct_14", "template_id": "ATR_PCT", "params": {"length": 14}, "style": {"color": "#26a69a", "line_width": 1.2}, "visible": true, "pane": "sub"}
    ]'::jsonb
)
ON CONFLICT (name) DO NOTHING;
