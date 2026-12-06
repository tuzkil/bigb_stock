-- bigb_stock M2 PostgreSQL business database initial schema (Tier 3)
-- Physical isolation invariant: market lake stays in data/raw/ + db/catalog.duckdb.
-- All CHAR(8) date columns enforce strict YYYYMMDD format via CHECK (col ~ '^[0-9]{8}$').

CREATE TABLE IF NOT EXISTS stocks_dim (
    code CHAR(6) NOT NULL CHECK (code ~ '^[0-9]{6}$'),
    exchange VARCHAR(4) NOT NULL CHECK (exchange IN ('SH', 'SZ', 'BJ', 'CSI', 'SI')),
    full_code VARCHAR(11) GENERATED ALWAYS AS (code || '.' || exchange) STORED,
    name VARCHAR(64) NOT NULL,
    industry VARCHAR(64) NOT NULL DEFAULT '',
    sw_industry_l1 VARCHAR(64) NOT NULL DEFAULT '',
    area VARCHAR(64) NOT NULL DEFAULT '',
    province VARCHAR(64) NOT NULL DEFAULT '',
    city VARCHAR(64) NOT NULL DEFAULT '',
    board VARCHAR(16) CHECK (board IS NULL OR board IN ('main', 'chinext', 'star', 'bse')),
    list_status VARCHAR(4) NOT NULL DEFAULT 'L' CHECK (list_status IN ('L', 'D', 'P')),
    list_date CHAR(8) CHECK (list_date IS NULL OR list_date ~ '^[0-9]{8}$'),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (code, exchange)
);

CREATE INDEX IF NOT EXISTS idx_stocks_dim_name ON stocks_dim (name);
CREATE INDEX IF NOT EXISTS idx_stocks_dim_industry ON stocks_dim (industry);
CREATE INDEX IF NOT EXISTS idx_stocks_dim_sw_l1 ON stocks_dim (sw_industry_l1);
CREATE INDEX IF NOT EXISTS idx_stocks_dim_area ON stocks_dim (area);

CREATE TABLE IF NOT EXISTS watch_items (
    id BIGSERIAL PRIMARY KEY,
    code CHAR(6) NOT NULL CHECK (code ~ '^[0-9]{6}$'),
    exchange VARCHAR(4) NOT NULL CHECK (exchange IN ('SH', 'SZ', 'BJ', 'CSI', 'SI')),
    group_name VARCHAR(64) NOT NULL DEFAULT 'default',
    source VARCHAR(16) NOT NULL DEFAULT 'manual' CHECK (source IN ('manual', 'ths', 'ai', 'wechat')),
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    ths_removed BOOLEAN NOT NULL DEFAULT FALSE,
    buy_zone_low NUMERIC(12, 4),
    buy_zone_high NUMERIC(12, 4),
    breakout_price NUMERIC(12, 4),
    stop_loss_price NUMERIC(12, 4),
    open_min_pct NUMERIC(6, 2) NOT NULL DEFAULT -4.0,
    open_max_pct NUMERIC(6, 2) NOT NULL DEFAULT 6.0,
    min_intraday_vol_ratio NUMERIC(8, 2) NOT NULL DEFAULT 1.0,
    require_above_vwap BOOLEAN NOT NULL DEFAULT FALSE,
    user_note TEXT NOT NULL DEFAULT '',
    ai_note TEXT NOT NULL DEFAULT '',
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_watch_items_code_exchange UNIQUE (code, exchange),
    CONSTRAINT fk_watch_items_stocks_dim
        FOREIGN KEY (code, exchange) REFERENCES stocks_dim (code, exchange) ON UPDATE CASCADE,
    CONSTRAINT chk_watch_stop_loss_positive
        CHECK (stop_loss_price IS NULL OR stop_loss_price > 0),
    CONSTRAINT chk_watch_buy_zone_positive
        CHECK ((buy_zone_low IS NULL OR buy_zone_low > 0) AND (buy_zone_high IS NULL OR buy_zone_high > 0)),
    CONSTRAINT chk_watch_buy_zone_order
        CHECK (buy_zone_low IS NULL OR buy_zone_high IS NULL OR buy_zone_low <= buy_zone_high),
    CONSTRAINT chk_watch_breakout_positive
        CHECK (breakout_price IS NULL OR breakout_price > 0),
    CONSTRAINT chk_watch_open_range
        CHECK (open_min_pct < open_max_pct)
);

CREATE INDEX IF NOT EXISTS idx_watch_items_group ON watch_items (group_name);
CREATE INDEX IF NOT EXISTS idx_watch_items_enabled ON watch_items (enabled);

CREATE OR REPLACE VIEW v_watch_items AS
SELECT
    w.id,
    w.code,
    w.exchange,
    s.full_code,
    s.name,
    s.industry,
    s.sw_industry_l1,
    s.area,
    s.province,
    s.city,
    s.board,
    w.group_name,
    w.source,
    w.enabled,
    w.ths_removed,
    w.buy_zone_low,
    w.buy_zone_high,
    w.breakout_price,
    w.stop_loss_price,
    w.open_min_pct,
    w.open_max_pct,
    w.min_intraday_vol_ratio,
    w.require_above_vwap,
    w.user_note,
    w.ai_note,
    w.updated_at
FROM watch_items w
JOIN stocks_dim s
  ON w.code = s.code AND w.exchange = s.exchange;

CREATE TABLE IF NOT EXISTS watch_audit_log (
    id BIGSERIAL PRIMARY KEY,
    watch_id BIGINT,
    code CHAR(6) NOT NULL,
    exchange VARCHAR(4) NOT NULL,
    actor VARCHAR(16) NOT NULL DEFAULT 'datagrip'
        CHECK (actor IN ('web', 'wechat', 'ths', 'datagrip', 'api', 'cli')),
    action VARCHAR(16) NOT NULL CHECK (action IN ('INSERT', 'UPDATE', 'DELETE')),
    before_json JSONB,
    after_json JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_watch_audit_code_ex ON watch_audit_log (code, exchange, created_at DESC);

CREATE OR REPLACE FUNCTION fn_watch_items_audit()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
DECLARE
    v_actor VARCHAR(16);
BEGIN
    v_actor := COALESCE(NULLIF(current_setting('app.actor', true), ''), 'datagrip');
    IF v_actor NOT IN ('web', 'wechat', 'ths', 'datagrip', 'api', 'cli') THEN
        v_actor := 'datagrip';
    END IF;

    IF TG_OP = 'INSERT' THEN
        INSERT INTO watch_audit_log (watch_id, code, exchange, actor, action, before_json, after_json)
        VALUES (NEW.id, NEW.code, NEW.exchange, v_actor, 'INSERT', NULL, to_jsonb(NEW));
        RETURN NEW;
    ELSIF TG_OP = 'UPDATE' THEN
        INSERT INTO watch_audit_log (watch_id, code, exchange, actor, action, before_json, after_json)
        VALUES (NEW.id, NEW.code, NEW.exchange, v_actor, 'UPDATE', to_jsonb(OLD), to_jsonb(NEW));
        RETURN NEW;
    ELSIF TG_OP = 'DELETE' THEN
        INSERT INTO watch_audit_log (watch_id, code, exchange, actor, action, before_json, after_json)
        VALUES (OLD.id, OLD.code, OLD.exchange, v_actor, 'DELETE', to_jsonb(OLD), NULL);
        RETURN OLD;
    END IF;
    RETURN NULL;
END;
$$;

DROP TRIGGER IF EXISTS trg_watch_items_audit ON watch_items;
CREATE TRIGGER trg_watch_items_audit
AFTER INSERT OR UPDATE OR DELETE ON watch_items
FOR EACH ROW
EXECUTE FUNCTION fn_watch_items_audit();

CREATE TABLE IF NOT EXISTS alert_history (
    id BIGSERIAL PRIMARY KEY,
    code CHAR(6) NOT NULL CHECK (code ~ '^[0-9]{6}$'),
    exchange VARCHAR(4) NOT NULL CHECK (exchange IN ('SH', 'SZ', 'BJ', 'CSI', 'SI')),
    trade_date CHAR(8) NOT NULL CHECK (trade_date ~ '^[0-9]{8}$'),
    alert_type VARCHAR(32) NOT NULL,
    trigger_price NUMERIC(12, 4),
    title VARCHAR(256) NOT NULL,
    body TEXT NOT NULL DEFAULT '',
    channels JSONB NOT NULL DEFAULT '[]'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_alert_history_date ON alert_history (trade_date DESC, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_alert_history_code_ex ON alert_history (code, exchange, created_at DESC);

CREATE TABLE IF NOT EXISTS pending_confirmations (
    token VARCHAR(64) PRIMARY KEY,
    short_code VARCHAR(8) NOT NULL,
    channel VARCHAR(32) NOT NULL DEFAULT 'wechat',
    user_id VARCHAR(128) NOT NULL,
    action_type VARCHAR(64) NOT NULL,
    payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    diff_summary TEXT NOT NULL DEFAULT '',
    expires_at TIMESTAMPTZ NOT NULL,
    status VARCHAR(16) NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'confirmed', 'cancelled', 'expired')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_pending_user_short_code
    ON pending_confirmations (user_id, short_code)
    WHERE status = 'pending';

CREATE INDEX IF NOT EXISTS idx_pending_user_status
    ON pending_confirmations (user_id, status, expires_at);

CREATE TABLE IF NOT EXISTS custom_indicators (
    id BIGSERIAL PRIMARY KEY,
    name VARCHAR(64) NOT NULL UNIQUE,
    display_mode VARCHAR(16) NOT NULL CHECK (display_mode IN ('overlay', 'pane')),
    formula TEXT NOT NULL,
    params_schema JSONB NOT NULL DEFAULT '{}'::jsonb,
    alert_enabled BOOLEAN NOT NULL DEFAULT FALSE,
    alert_timeframe VARCHAR(16),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS chart_presets (
    id BIGSERIAL PRIMARY KEY,
    name VARCHAR(64) NOT NULL UNIQUE,
    is_default BOOLEAN NOT NULL DEFAULT FALSE,
    timeframe VARCHAR(16) NOT NULL DEFAULT '1D',
    instances JSONB NOT NULL DEFAULT '[]'::jsonb,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS case_knowledge_base (
    id BIGSERIAL PRIMARY KEY,
    code CHAR(6) NOT NULL CHECK (code ~ '^[0-9]{6}$'),
    exchange VARCHAR(4) NOT NULL CHECK (exchange IN ('SH', 'SZ', 'BJ', 'CSI', 'SI')),
    name VARCHAR(64) NOT NULL DEFAULT '',
    industry VARCHAR(64) NOT NULL DEFAULT '',
    area VARCHAR(64) NOT NULL DEFAULT '',
    timeframe VARCHAR(16) NOT NULL DEFAULT '1D',
    start_date CHAR(8) NOT NULL CHECK (start_date ~ '^[0-9]{8}$'),
    end_date CHAR(8) NOT NULL CHECK (end_date ~ '^[0-9]{8}$'),
    title VARCHAR(256) NOT NULL,
    outcome_tag VARCHAR(32) NOT NULL DEFAULT 'neutral',
    tags TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],
    template_version VARCHAR(16) NOT NULL DEFAULT 'v1',
    structured_content JSONB NOT NULL DEFAULT '{}'::jsonb,
    feature_snapshot JSONB NOT NULL DEFAULT '{}'::jsonb,
    chart_image_path TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_case_date_order CHECK (start_date <= end_date)
);

CREATE INDEX IF NOT EXISTS idx_case_kb_code_ex ON case_knowledge_base (code, exchange);
CREATE INDEX IF NOT EXISTS idx_case_kb_outcome ON case_knowledge_base (outcome_tag);

CREATE TABLE IF NOT EXISTS ths_sync_state (
    id BIGSERIAL PRIMARY KEY,
    cookie_encrypted TEXT NOT NULL DEFAULT '',
    status VARCHAR(32) NOT NULL DEFAULT 'idle',
    last_sync_at TIMESTAMPTZ,
    last_error TEXT NOT NULL DEFAULT '',
    synced_count INTEGER NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS auth_sessions (
    id BIGSERIAL PRIMARY KEY,
    token_hash VARCHAR(128) NOT NULL UNIQUE,
    device_label VARCHAR(128) NOT NULL DEFAULT '',
    expires_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_auth_sessions_expires ON auth_sessions (expires_at);
