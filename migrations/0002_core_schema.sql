CREATE TABLE users (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    email TEXT NOT NULL UNIQUE,
    password_hash TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    is_active BOOLEAN NOT NULL DEFAULT TRUE
);

CREATE TABLE exchange_keys (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    exchange TEXT NOT NULL,
    label TEXT NOT NULL,
    api_key_enc TEXT NOT NULL,
    api_secret_enc TEXT NOT NULL,
    is_testnet BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (user_id, exchange, label)
);

CREATE TABLE bots (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    exchange_key_id UUID NOT NULL REFERENCES exchange_keys(id),
    name TEXT NOT NULL,
    exchange TEXT NOT NULL,
    symbol TEXT NOT NULL,
    strategy TEXT NOT NULL,
    config JSONB NOT NULL,
    risk_config JSONB NOT NULL,
    status TEXT NOT NULL DEFAULT 'stopped',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE trades (
    id UUID NOT NULL DEFAULT gen_random_uuid(),
    bot_id UUID NOT NULL REFERENCES bots(id),
    user_id UUID NOT NULL REFERENCES users(id),
    exchange TEXT NOT NULL,
    symbol TEXT NOT NULL,
    order_id TEXT NOT NULL,
    side TEXT NOT NULL,
    qty NUMERIC(20, 8) NOT NULL,
    price NUMERIC(20, 8) NOT NULL,
    fee NUMERIC(20, 8) NOT NULL DEFAULT 0,
    fee_asset TEXT NOT NULL DEFAULT 'USDT',
    realized_pnl NUMERIC(20, 8),
    strategy TEXT NOT NULL,
    executed_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (id, executed_at)
);

CREATE TABLE pnl_snapshots (
    bot_id UUID NOT NULL REFERENCES bots(id),
    user_id UUID NOT NULL REFERENCES users(id),
    equity NUMERIC(20, 8) NOT NULL,
    unrealized_pnl NUMERIC(20, 8) NOT NULL DEFAULT 0,
    realized_pnl NUMERIC(20, 8) NOT NULL DEFAULT 0,
    drawdown_pct NUMERIC(10, 4) NOT NULL DEFAULT 0,
    snapshot_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (bot_id, snapshot_at)
);

CREATE TABLE candles (
    exchange TEXT NOT NULL,
    symbol TEXT NOT NULL,
    interval TEXT NOT NULL,
    open_time TIMESTAMPTZ NOT NULL,
    open NUMERIC(20, 8) NOT NULL,
    high NUMERIC(20, 8) NOT NULL,
    low NUMERIC(20, 8) NOT NULL,
    close NUMERIC(20, 8) NOT NULL,
    volume NUMERIC(30, 8) NOT NULL,
    PRIMARY KEY (exchange, symbol, interval, open_time)
);

CREATE TABLE risk_events (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    bot_id UUID NOT NULL REFERENCES bots(id),
    user_id UUID NOT NULL REFERENCES users(id),
    rule TEXT NOT NULL,
    value NUMERIC,
    threshold NUMERIC,
    action TEXT NOT NULL,
    detail JSONB,
    occurred_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE audit_log (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID,
    action TEXT NOT NULL,
    resource TEXT,
    resource_id UUID,
    ip_address INET,
    user_agent TEXT,
    detail JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE admin_users (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    username TEXT NOT NULL UNIQUE,
    email TEXT NOT NULL UNIQUE,
    password_hash TEXT NOT NULL,
    role TEXT NOT NULL DEFAULT 'operator',
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    last_login_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE system_settings (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    description TEXT,
    updated_by UUID REFERENCES admin_users(id),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE invoice_types (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    code TEXT NOT NULL UNIQUE,
    name TEXT NOT NULL,
    description TEXT,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE invoices (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    invoice_number TEXT NOT NULL UNIQUE,
    user_id UUID NOT NULL REFERENCES users(id),
    invoice_type_id UUID NOT NULL REFERENCES invoice_types(id),
    chain TEXT NOT NULL,
    network TEXT NOT NULL,
    amount_usdt NUMERIC(20, 6) NOT NULL,
    wallet_index BIGINT NOT NULL UNIQUE,
    wallet_address TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    description TEXT,
    due_at TIMESTAMPTZ NOT NULL,
    paid_at TIMESTAMPTZ,
    expired_at TIMESTAMPTZ,
    metadata JSONB,
    created_by_admin UUID REFERENCES admin_users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE SEQUENCE invoice_wallet_index_seq START 1 INCREMENT 1;

CREATE TABLE payments (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    invoice_id UUID NOT NULL REFERENCES invoices(id),
    chain TEXT NOT NULL,
    network TEXT NOT NULL,
    tx_hash TEXT NOT NULL,
    block_number BIGINT NOT NULL,
    block_hash TEXT,
    from_address TEXT NOT NULL,
    to_address TEXT NOT NULL,
    token_address TEXT NOT NULL,
    amount_raw TEXT NOT NULL,
    amount_usdt NUMERIC(20, 6) NOT NULL,
    confirmations INT NOT NULL DEFAULT 0,
    required_confirmations INT NOT NULL,
    status TEXT NOT NULL DEFAULT 'confirming',
    detected_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    confirmed_at TIMESTAMPTZ,
    UNIQUE (chain, tx_hash)
);

CREATE TABLE payment_scan_checkpoints (
    chain TEXT PRIMARY KEY,
    last_block BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_trades_bot_id_executed_at ON trades (bot_id, executed_at DESC);
CREATE INDEX idx_trades_user_id_executed_at ON trades (user_id, executed_at DESC);
CREATE INDEX idx_pnl_snapshots_bot_id_at ON pnl_snapshots (bot_id, snapshot_at DESC);
CREATE INDEX idx_bots_user_id_status ON bots (user_id, status);
CREATE INDEX idx_risk_events_bot_id ON risk_events (bot_id, occurred_at DESC);
CREATE INDEX idx_invoices_user_id_status ON invoices (user_id, status);
CREATE INDEX idx_invoices_status_due ON invoices (status, due_at) WHERE status = 'pending';
CREATE INDEX idx_invoices_wallet_address ON invoices (wallet_address);
CREATE INDEX idx_invoices_chain_status ON invoices (chain, network, status);
CREATE INDEX idx_payments_invoice_id ON payments (invoice_id);
CREATE INDEX idx_payments_chain_status ON payments (chain, status) WHERE status = 'confirming';
CREATE INDEX idx_payments_tx_hash ON payments (chain, tx_hash);