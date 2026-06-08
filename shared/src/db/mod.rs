use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde_json::Value;
use sqlx::{PgPool, postgres::PgPoolOptions, types::Json};
use uuid::Uuid;

use crate::error::{AppError, AppResult};

#[derive(Debug, Clone)]
pub struct Database {
    pool: PgPool,
}

impl Database {
    pub async fn connect(database_url: &str) -> AppResult<Self> {
        Self::connect_with_max_connections(database_url, 10).await
    }

    pub async fn connect_with_max_connections(
        database_url: &str,
        max_connections: u32,
    ) -> AppResult<Self> {
        let pool = PgPoolOptions::new()
            .max_connections(max_connections)
            .connect(database_url)
            .await?;
        Ok(Self { pool })
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    pub async fn ping(&self) -> AppResult<()> {
        let _ = sqlx::query!("SELECT 1 AS one")
            .fetch_one(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn migrate(&self) -> AppResult<()> {
        sqlx::migrate!("../migrations").run(&self.pool).await?;
        Ok(())
    }

    pub async fn tables_exist(&self) -> AppResult<bool> {
        let row = sqlx::query!(
            "SELECT EXISTS (
                SELECT 1
                FROM information_schema.tables
                WHERE table_schema = 'public' AND table_name = 'users'
            ) AS \"exists!\"",
        )
        .fetch_one(&self.pool)
        .await?;

        Ok(row.exists)
    }

    pub fn users(&self) -> UserRepository<'_> {
        UserRepository { pool: &self.pool }
    }

    pub fn exchange_keys(&self) -> ExchangeKeyRepository<'_> {
        ExchangeKeyRepository { pool: &self.pool }
    }

    pub fn bots(&self) -> BotRepository<'_> {
        BotRepository { pool: &self.pool }
    }

    pub fn trades(&self) -> TradeRepository<'_> {
        TradeRepository { pool: &self.pool }
    }

    pub fn pnl_snapshots(&self) -> PnlSnapshotRepository<'_> {
        PnlSnapshotRepository { pool: &self.pool }
    }

    pub fn candles(&self) -> CandleRepository<'_> {
        CandleRepository { pool: &self.pool }
    }

    pub fn risk_events(&self) -> RiskEventRepository<'_> {
        RiskEventRepository { pool: &self.pool }
    }

    pub fn audit_logs(&self) -> AuditLogRepository<'_> {
        AuditLogRepository { pool: &self.pool }
    }

    pub fn admin_users(&self) -> AdminUserRepository<'_> {
        AdminUserRepository { pool: &self.pool }
    }

    pub fn system_settings(&self) -> SystemSettingRepository<'_> {
        SystemSettingRepository { pool: &self.pool }
    }

    pub fn invoice_types(&self) -> InvoiceTypeRepository<'_> {
        InvoiceTypeRepository { pool: &self.pool }
    }

    pub fn invoices(&self) -> InvoiceRepository<'_> {
        InvoiceRepository { pool: &self.pool }
    }

    pub fn payments(&self) -> PaymentRepository<'_> {
        PaymentRepository { pool: &self.pool }
    }

    pub fn payment_scan_checkpoints(&self) -> PaymentScanCheckpointRepository<'_> {
        PaymentScanCheckpointRepository { pool: &self.pool }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UserRecord {
    pub id: Uuid,
    pub email: String,
    pub password_hash: String,
    pub created_at: DateTime<Utc>,
    pub is_active: bool,
}

#[derive(Debug, Clone)]
pub struct NewUser {
    pub email: String,
    pub password_hash: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExchangeKeyRecord {
    pub id: Uuid,
    pub user_id: Uuid,
    pub exchange: String,
    pub label: String,
    pub api_key_enc: String,
    pub api_secret_enc: String,
    pub is_testnet: bool,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct NewExchangeKey {
    pub user_id: Uuid,
    pub exchange: String,
    pub label: String,
    pub api_key_enc: String,
    pub api_secret_enc: String,
    pub is_testnet: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BotRecord {
    pub id: Uuid,
    pub user_id: Uuid,
    pub exchange_key_id: Uuid,
    pub name: String,
    pub exchange: String,
    pub symbol: String,
    pub strategy: String,
    pub config: Value,
    pub risk_config: Value,
    pub status: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct NewBot {
    pub user_id: Uuid,
    pub exchange_key_id: Uuid,
    pub name: String,
    pub exchange: String,
    pub symbol: String,
    pub strategy: String,
    pub config: Value,
    pub risk_config: Value,
    pub status: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TradeRecord {
    pub id: Uuid,
    pub bot_id: Uuid,
    pub user_id: Uuid,
    pub exchange: String,
    pub symbol: String,
    pub order_id: String,
    pub side: String,
    pub qty: Decimal,
    pub price: Decimal,
    pub fee: Decimal,
    pub fee_asset: String,
    pub realized_pnl: Option<Decimal>,
    pub strategy: String,
    pub executed_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct NewTrade {
    pub bot_id: Uuid,
    pub user_id: Uuid,
    pub exchange: String,
    pub symbol: String,
    pub order_id: String,
    pub side: String,
    pub qty: Decimal,
    pub price: Decimal,
    pub fee: Decimal,
    pub fee_asset: String,
    pub realized_pnl: Option<Decimal>,
    pub strategy: String,
    pub executed_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PnlSnapshotRecord {
    pub bot_id: Uuid,
    pub user_id: Uuid,
    pub equity: Decimal,
    pub unrealized_pnl: Decimal,
    pub realized_pnl: Decimal,
    pub drawdown_pct: Decimal,
    pub snapshot_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct NewPnlSnapshot {
    pub bot_id: Uuid,
    pub user_id: Uuid,
    pub equity: Decimal,
    pub unrealized_pnl: Decimal,
    pub realized_pnl: Decimal,
    pub drawdown_pct: Decimal,
    pub snapshot_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct CandleRecord {
    pub exchange: String,
    pub symbol: String,
    pub interval: String,
    pub open_time: DateTime<Utc>,
    pub open: Decimal,
    pub high: Decimal,
    pub low: Decimal,
    pub close: Decimal,
    pub volume: Decimal,
}

#[derive(Debug, Clone)]
pub struct NewCandle {
    pub exchange: String,
    pub symbol: String,
    pub interval: String,
    pub open_time: DateTime<Utc>,
    pub open: Decimal,
    pub high: Decimal,
    pub low: Decimal,
    pub close: Decimal,
    pub volume: Decimal,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RiskEventRecord {
    pub id: Uuid,
    pub bot_id: Uuid,
    pub user_id: Uuid,
    pub rule: String,
    pub value: Option<Decimal>,
    pub threshold: Option<Decimal>,
    pub action: String,
    pub detail: Option<Value>,
    pub occurred_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct NewRiskEvent {
    pub bot_id: Uuid,
    pub user_id: Uuid,
    pub rule: String,
    pub value: Option<Decimal>,
    pub threshold: Option<Decimal>,
    pub action: String,
    pub detail: Option<Value>,
    pub occurred_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AuditLogRecord {
    pub id: Uuid,
    pub user_id: Option<Uuid>,
    pub action: String,
    pub resource: Option<String>,
    pub resource_id: Option<Uuid>,
    pub ip_address: Option<String>,
    pub user_agent: Option<String>,
    pub detail: Option<Value>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct NewAuditLog {
    pub user_id: Option<Uuid>,
    pub action: String,
    pub resource: Option<String>,
    pub resource_id: Option<Uuid>,
    pub ip_address: Option<String>,
    pub user_agent: Option<String>,
    pub detail: Option<Value>,
}

#[derive(Debug)]
struct AuditLogRow {
    id: Uuid,
    user_id: Option<Uuid>,
    action: String,
    resource: Option<String>,
    resource_id: Option<Uuid>,
    ip_address: Option<String>,
    user_agent: Option<String>,
    detail: Option<Json<Value>>,
    created_at: DateTime<Utc>,
}

impl From<AuditLogRow> for AuditLogRecord {
    fn from(value: AuditLogRow) -> Self {
        Self {
            id: value.id,
            user_id: value.user_id,
            action: value.action,
            resource: value.resource,
            resource_id: value.resource_id,
            ip_address: value.ip_address,
            user_agent: value.user_agent,
            detail: value.detail.map(|detail| detail.0),
            created_at: value.created_at,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdminUserRecord {
    pub id: Uuid,
    pub username: String,
    pub email: String,
    pub password_hash: String,
    pub role: String,
    pub is_active: bool,
    pub last_login_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct NewAdminUser {
    pub username: String,
    pub email: String,
    pub password_hash: String,
    pub role: String,
    pub is_active: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SystemSettingRecord {
    pub key: String,
    pub value: String,
    pub description: Option<String>,
    pub updated_by: Option<Uuid>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct NewSystemSetting {
    pub key: String,
    pub value: String,
    pub description: Option<String>,
    pub updated_by: Option<Uuid>,
}

#[derive(Debug)]
struct RiskEventRow {
    id: Uuid,
    bot_id: Uuid,
    user_id: Uuid,
    rule: String,
    value: Option<Decimal>,
    threshold: Option<Decimal>,
    action: String,
    detail: Option<Json<Value>>,
    occurred_at: DateTime<Utc>,
}

impl From<RiskEventRow> for RiskEventRecord {
    fn from(value: RiskEventRow) -> Self {
        Self {
            id: value.id,
            bot_id: value.bot_id,
            user_id: value.user_id,
            rule: value.rule,
            value: value.value,
            threshold: value.threshold,
            action: value.action,
            detail: value.detail.map(|detail| detail.0),
            occurred_at: value.occurred_at,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvoiceTypeRecord {
    pub id: Uuid,
    pub code: String,
    pub name: String,
    pub description: Option<String>,
    pub is_active: bool,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct NewInvoiceType {
    pub code: String,
    pub name: String,
    pub description: Option<String>,
    pub is_active: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct InvoiceRecord {
    pub id: Uuid,
    pub invoice_number: String,
    pub user_id: Uuid,
    pub invoice_type_id: Uuid,
    pub chain: String,
    pub network: String,
    pub amount_usdt: Decimal,
    pub wallet_index: i64,
    pub wallet_address: String,
    pub status: String,
    pub description: Option<String>,
    pub due_at: DateTime<Utc>,
    pub paid_at: Option<DateTime<Utc>>,
    pub expired_at: Option<DateTime<Utc>>,
    pub metadata: Option<Value>,
    pub created_by_admin: Option<Uuid>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct NewInvoice {
    pub invoice_number: String,
    pub user_id: Uuid,
    pub invoice_type_id: Uuid,
    pub chain: String,
    pub network: String,
    pub amount_usdt: Decimal,
    pub wallet_index: i64,
    pub wallet_address: String,
    pub status: String,
    pub description: Option<String>,
    pub due_at: DateTime<Utc>,
    pub paid_at: Option<DateTime<Utc>>,
    pub expired_at: Option<DateTime<Utc>>,
    pub metadata: Option<Value>,
    pub created_by_admin: Option<Uuid>,
}

#[derive(Debug)]
struct InvoiceRow {
    id: Uuid,
    invoice_number: String,
    user_id: Uuid,
    invoice_type_id: Uuid,
    chain: String,
    network: String,
    amount_usdt: Decimal,
    wallet_index: i64,
    wallet_address: String,
    status: String,
    description: Option<String>,
    due_at: DateTime<Utc>,
    paid_at: Option<DateTime<Utc>>,
    expired_at: Option<DateTime<Utc>>,
    metadata: Option<Json<Value>>,
    created_by_admin: Option<Uuid>,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
}

impl From<InvoiceRow> for InvoiceRecord {
    fn from(value: InvoiceRow) -> Self {
        Self {
            id: value.id,
            invoice_number: value.invoice_number,
            user_id: value.user_id,
            invoice_type_id: value.invoice_type_id,
            chain: value.chain,
            network: value.network,
            amount_usdt: value.amount_usdt,
            wallet_index: value.wallet_index,
            wallet_address: value.wallet_address,
            status: value.status,
            description: value.description,
            due_at: value.due_at,
            paid_at: value.paid_at,
            expired_at: value.expired_at,
            metadata: value.metadata.map(|metadata| metadata.0),
            created_by_admin: value.created_by_admin,
            created_at: value.created_at,
            updated_at: value.updated_at,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct PaymentRecord {
    pub id: Uuid,
    pub invoice_id: Uuid,
    pub chain: String,
    pub network: String,
    pub tx_hash: String,
    pub block_number: i64,
    pub block_hash: Option<String>,
    pub from_address: String,
    pub to_address: String,
    pub token_address: String,
    pub amount_raw: String,
    pub amount_usdt: Decimal,
    pub confirmations: i32,
    pub required_confirmations: i32,
    pub status: String,
    pub detected_at: DateTime<Utc>,
    pub confirmed_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone)]
pub struct NewPayment {
    pub invoice_id: Uuid,
    pub chain: String,
    pub network: String,
    pub tx_hash: String,
    pub block_number: i64,
    pub block_hash: Option<String>,
    pub from_address: String,
    pub to_address: String,
    pub token_address: String,
    pub amount_raw: String,
    pub amount_usdt: Decimal,
    pub confirmations: i32,
    pub required_confirmations: i32,
    pub status: String,
    pub detected_at: Option<DateTime<Utc>>,
    pub confirmed_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PaymentScanCheckpointRecord {
    pub chain: String,
    pub last_block: i64,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct NewPaymentScanCheckpoint {
    pub chain: String,
    pub last_block: i64,
}

#[derive(Debug)]
struct BotRow {
    id: Uuid,
    user_id: Uuid,
    exchange_key_id: Uuid,
    name: String,
    exchange: String,
    symbol: String,
    strategy: String,
    config: Json<Value>,
    risk_config: Json<Value>,
    status: String,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
}

impl From<BotRow> for BotRecord {
    fn from(value: BotRow) -> Self {
        Self {
            id: value.id,
            user_id: value.user_id,
            exchange_key_id: value.exchange_key_id,
            name: value.name,
            exchange: value.exchange,
            symbol: value.symbol,
            strategy: value.strategy,
            config: value.config.0,
            risk_config: value.risk_config.0,
            status: value.status,
            created_at: value.created_at,
            updated_at: value.updated_at,
        }
    }
}

#[derive(Debug, Clone)]
pub struct UserRepository<'a> {
    pool: &'a PgPool,
}

impl<'a> UserRepository<'a> {
    pub async fn create(&self, input: &NewUser) -> AppResult<UserRecord> {
        sqlx::query_as!(
            UserRecord,
            "INSERT INTO users (email, password_hash)
             VALUES ($1, $2)
             RETURNING id, email, password_hash, created_at, is_active",
            &input.email,
            &input.password_hash,
        )
        .fetch_one(self.pool)
        .await
        .map_err(AppError::from)
    }

    pub async fn find_by_id(&self, user_id: Uuid) -> AppResult<Option<UserRecord>> {
        sqlx::query_as!(
            UserRecord,
            "SELECT id, email, password_hash, created_at, is_active
             FROM users
             WHERE id = $1",
            user_id,
        )
        .fetch_optional(self.pool)
        .await
        .map_err(AppError::from)
    }

    pub async fn find_by_email(&self, email: &str) -> AppResult<Option<UserRecord>> {
        sqlx::query_as!(
            UserRecord,
            "SELECT id, email, password_hash, created_at, is_active
             FROM users
             WHERE email = $1",
            email,
        )
        .fetch_optional(self.pool)
        .await
        .map_err(AppError::from)
    }

    pub async fn update_active(&self, user_id: Uuid, is_active: bool) -> AppResult<UserRecord> {
        sqlx::query_as!(
            UserRecord,
            "UPDATE users
             SET is_active = $2
             WHERE id = $1
             RETURNING id, email, password_hash, created_at, is_active",
            user_id,
            is_active,
        )
        .fetch_one(self.pool)
        .await
        .map_err(AppError::from)
    }

    pub async fn delete(&self, user_id: Uuid) -> AppResult<bool> {
        let result = sqlx::query!("DELETE FROM users WHERE id = $1", user_id)
            .execute(self.pool)
            .await?;
        Ok(result.rows_affected() > 0)
    }
}

#[derive(Debug, Clone)]
pub struct ExchangeKeyRepository<'a> {
    pool: &'a PgPool,
}

impl<'a> ExchangeKeyRepository<'a> {
    pub async fn create(&self, input: &NewExchangeKey) -> AppResult<ExchangeKeyRecord> {
        sqlx::query_as!(
            ExchangeKeyRecord,
            "INSERT INTO exchange_keys (
                user_id, exchange, label, api_key_enc, api_secret_enc, is_testnet
             )
             VALUES ($1, $2, $3, $4, $5, $6)
             RETURNING
                id, user_id, exchange, label, api_key_enc, api_secret_enc, is_testnet, created_at",
            input.user_id,
            &input.exchange,
            &input.label,
            &input.api_key_enc,
            &input.api_secret_enc,
            input.is_testnet,
        )
        .fetch_one(self.pool)
        .await
        .map_err(AppError::from)
    }

    pub async fn find_by_id(&self, id: Uuid) -> AppResult<Option<ExchangeKeyRecord>> {
        sqlx::query_as!(
            ExchangeKeyRecord,
            "SELECT
                id, user_id, exchange, label, api_key_enc, api_secret_enc, is_testnet, created_at
             FROM exchange_keys
             WHERE id = $1",
            id,
        )
        .fetch_optional(self.pool)
        .await
        .map_err(AppError::from)
    }

    pub async fn list_by_user(&self, user_id: Uuid) -> AppResult<Vec<ExchangeKeyRecord>> {
        sqlx::query_as!(
            ExchangeKeyRecord,
            "SELECT
                id, user_id, exchange, label, api_key_enc, api_secret_enc, is_testnet, created_at
             FROM exchange_keys
             WHERE user_id = $1
             ORDER BY created_at ASC",
            user_id,
        )
        .fetch_all(self.pool)
        .await
        .map_err(AppError::from)
    }

    pub async fn delete(&self, id: Uuid) -> AppResult<bool> {
        let result = sqlx::query!("DELETE FROM exchange_keys WHERE id = $1", id)
            .execute(self.pool)
            .await?;
        Ok(result.rows_affected() > 0)
    }
}

#[derive(Debug, Clone)]
pub struct BotRepository<'a> {
    pool: &'a PgPool,
}

impl<'a> BotRepository<'a> {
    pub async fn create(&self, input: &NewBot) -> AppResult<BotRecord> {
        let row = sqlx::query!(
            "INSERT INTO bots (
                user_id, exchange_key_id, name, exchange, symbol, strategy, config, risk_config, status
             )
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
             RETURNING
                id, user_id, exchange_key_id, name, exchange, symbol, strategy,
                config as \"config!: Json<Value>\",
                risk_config as \"risk_config!: Json<Value>\",
                status, created_at, updated_at",
            input.user_id,
            input.exchange_key_id,
            &input.name,
            &input.exchange,
            &input.symbol,
            &input.strategy,
            Json(&input.config) as _,
            Json(&input.risk_config) as _,
            &input.status,
        )
        .fetch_one(self.pool)
        .await?;

        Ok(BotRow {
            id: row.id,
            user_id: row.user_id,
            exchange_key_id: row.exchange_key_id,
            name: row.name,
            exchange: row.exchange,
            symbol: row.symbol,
            strategy: row.strategy,
            config: row.config,
            risk_config: row.risk_config,
            status: row.status,
            created_at: row.created_at,
            updated_at: row.updated_at,
        }
        .into())
    }

    pub async fn find_by_id(&self, id: Uuid) -> AppResult<Option<BotRecord>> {
        let row = sqlx::query!(
            "SELECT
                id, user_id, exchange_key_id, name, exchange, symbol, strategy,
                config as \"config!: Json<Value>\",
                risk_config as \"risk_config!: Json<Value>\",
                status, created_at, updated_at
             FROM bots
             WHERE id = $1",
            id,
        )
        .fetch_optional(self.pool)
        .await?;

        Ok(row.map(|row| {
            BotRow {
                id: row.id,
                user_id: row.user_id,
                exchange_key_id: row.exchange_key_id,
                name: row.name,
                exchange: row.exchange,
                symbol: row.symbol,
                strategy: row.strategy,
                config: row.config,
                risk_config: row.risk_config,
                status: row.status,
                created_at: row.created_at,
                updated_at: row.updated_at,
            }
            .into()
        }))
    }

    pub async fn list_by_user(&self, user_id: Uuid) -> AppResult<Vec<BotRecord>> {
        let rows = sqlx::query!(
            "SELECT
                id, user_id, exchange_key_id, name, exchange, symbol, strategy,
                config as \"config!: Json<Value>\",
                risk_config as \"risk_config!: Json<Value>\",
                status, created_at, updated_at
             FROM bots
             WHERE user_id = $1
             ORDER BY created_at ASC",
            user_id,
        )
        .fetch_all(self.pool)
        .await?;

        Ok(rows
            .into_iter()
            .map(|row| BotRow {
                id: row.id,
                user_id: row.user_id,
                exchange_key_id: row.exchange_key_id,
                name: row.name,
                exchange: row.exchange,
                symbol: row.symbol,
                strategy: row.strategy,
                config: row.config,
                risk_config: row.risk_config,
                status: row.status,
                created_at: row.created_at,
                updated_at: row.updated_at,
            })
            .map(Into::into)
            .collect())
    }

    pub async fn update_status(&self, id: Uuid, status: &str) -> AppResult<BotRecord> {
        let row = sqlx::query!(
            "UPDATE bots
             SET status = $2, updated_at = NOW()
             WHERE id = $1
             RETURNING
                id, user_id, exchange_key_id, name, exchange, symbol, strategy,
                config as \"config!: Json<Value>\",
                risk_config as \"risk_config!: Json<Value>\",
                status, created_at, updated_at",
            id,
            status,
        )
        .fetch_one(self.pool)
        .await?;

        Ok(BotRow {
            id: row.id,
            user_id: row.user_id,
            exchange_key_id: row.exchange_key_id,
            name: row.name,
            exchange: row.exchange,
            symbol: row.symbol,
            strategy: row.strategy,
            config: row.config,
            risk_config: row.risk_config,
            status: row.status,
            created_at: row.created_at,
            updated_at: row.updated_at,
        }
        .into())
    }

    pub async fn delete(&self, id: Uuid) -> AppResult<bool> {
        let result = sqlx::query!("DELETE FROM bots WHERE id = $1", id)
            .execute(self.pool)
            .await?;
        Ok(result.rows_affected() > 0)
    }
}

#[derive(Debug, Clone)]
pub struct TradeRepository<'a> {
    pool: &'a PgPool,
}

impl<'a> TradeRepository<'a> {
    pub async fn create(&self, input: &NewTrade) -> AppResult<TradeRecord> {
        sqlx::query_as!(
            TradeRecord,
            "INSERT INTO trades (
                bot_id, user_id, exchange, symbol, order_id, side, qty, price, fee,
                fee_asset, realized_pnl, strategy, executed_at
             )
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
             RETURNING
                id, bot_id, user_id, exchange, symbol, order_id, side, qty, price, fee,
                fee_asset, realized_pnl, strategy, executed_at",
            input.bot_id,
            input.user_id,
            &input.exchange,
            &input.symbol,
            &input.order_id,
            &input.side,
            &input.qty,
            &input.price,
            &input.fee,
            &input.fee_asset,
            input.realized_pnl.as_ref(),
            &input.strategy,
            input.executed_at,
        )
        .fetch_one(self.pool)
        .await
        .map_err(AppError::from)
    }

    pub async fn list_by_bot(&self, bot_id: Uuid) -> AppResult<Vec<TradeRecord>> {
        sqlx::query_as!(
            TradeRecord,
            "SELECT
                id, bot_id, user_id, exchange, symbol, order_id, side, qty, price, fee,
                fee_asset, realized_pnl, strategy, executed_at
             FROM trades
             WHERE bot_id = $1
             ORDER BY executed_at ASC",
            bot_id,
        )
        .fetch_all(self.pool)
        .await
        .map_err(AppError::from)
    }

    pub async fn find_by_id(&self, id: Uuid) -> AppResult<Option<TradeRecord>> {
        sqlx::query_as!(
            TradeRecord,
            "SELECT
                id, bot_id, user_id, exchange, symbol, order_id, side, qty, price, fee,
                fee_asset, realized_pnl, strategy, executed_at
             FROM trades
             WHERE id = $1",
            id,
        )
        .fetch_optional(self.pool)
        .await
        .map_err(AppError::from)
    }

    pub async fn delete(&self, id: Uuid) -> AppResult<bool> {
        let result = sqlx::query!("DELETE FROM trades WHERE id = $1", id)
            .execute(self.pool)
            .await?;
        Ok(result.rows_affected() > 0)
    }

    pub async fn delete_by_bot(&self, bot_id: Uuid) -> AppResult<u64> {
        let result = sqlx::query!("DELETE FROM trades WHERE bot_id = $1", bot_id)
            .execute(self.pool)
            .await?;
        Ok(result.rows_affected())
    }
}

#[derive(Debug, Clone)]
pub struct PnlSnapshotRepository<'a> {
    pool: &'a PgPool,
}

impl<'a> PnlSnapshotRepository<'a> {
    pub async fn create(&self, input: &NewPnlSnapshot) -> AppResult<PnlSnapshotRecord> {
        sqlx::query_as!(
            PnlSnapshotRecord,
            "INSERT INTO pnl_snapshots (
                bot_id, user_id, equity, unrealized_pnl, realized_pnl, drawdown_pct, snapshot_at
             )
             VALUES ($1, $2, $3, $4, $5, $6, $7)
             RETURNING
                bot_id, user_id, equity, unrealized_pnl, realized_pnl, drawdown_pct, snapshot_at",
            input.bot_id,
            input.user_id,
            &input.equity,
            &input.unrealized_pnl,
            &input.realized_pnl,
            &input.drawdown_pct,
            input.snapshot_at,
        )
        .fetch_one(self.pool)
        .await
        .map_err(AppError::from)
    }

    pub async fn list_by_bot(&self, bot_id: Uuid) -> AppResult<Vec<PnlSnapshotRecord>> {
        sqlx::query_as!(
            PnlSnapshotRecord,
            "SELECT
                bot_id, user_id, equity, unrealized_pnl, realized_pnl, drawdown_pct, snapshot_at
             FROM pnl_snapshots
             WHERE bot_id = $1
             ORDER BY snapshot_at ASC",
            bot_id,
        )
        .fetch_all(self.pool)
        .await
        .map_err(AppError::from)
    }

    pub async fn latest_by_bot(&self, bot_id: Uuid) -> AppResult<Option<PnlSnapshotRecord>> {
        sqlx::query_as!(
            PnlSnapshotRecord,
            "SELECT
                bot_id, user_id, equity, unrealized_pnl, realized_pnl, drawdown_pct, snapshot_at
             FROM pnl_snapshots
             WHERE bot_id = $1
             ORDER BY snapshot_at DESC
             LIMIT 1",
            bot_id,
        )
        .fetch_optional(self.pool)
        .await
        .map_err(AppError::from)
    }

    pub async fn delete_by_bot(&self, bot_id: Uuid) -> AppResult<u64> {
        let result = sqlx::query!("DELETE FROM pnl_snapshots WHERE bot_id = $1", bot_id)
            .execute(self.pool)
            .await?;
        Ok(result.rows_affected())
    }
}

#[derive(Debug, Clone)]
pub struct CandleRepository<'a> {
    pool: &'a PgPool,
}

impl<'a> CandleRepository<'a> {
    pub async fn upsert(&self, input: &NewCandle) -> AppResult<CandleRecord> {
        sqlx::query_as!(
            CandleRecord,
            "INSERT INTO candles (
                exchange, symbol, interval, open_time, open, high, low, close, volume
             )
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
             ON CONFLICT (exchange, symbol, interval, open_time) DO UPDATE
             SET
                open = EXCLUDED.open,
                high = EXCLUDED.high,
                low = EXCLUDED.low,
                close = EXCLUDED.close,
                volume = EXCLUDED.volume
             RETURNING exchange, symbol, interval, open_time, open, high, low, close, volume",
            &input.exchange,
            &input.symbol,
            &input.interval,
            input.open_time,
            &input.open,
            &input.high,
            &input.low,
            &input.close,
            &input.volume,
        )
        .fetch_one(self.pool)
        .await
        .map_err(AppError::from)
    }

    pub async fn list_by_symbol(
        &self,
        exchange: &str,
        symbol: &str,
        interval: &str,
    ) -> AppResult<Vec<CandleRecord>> {
        sqlx::query_as!(
            CandleRecord,
            "SELECT exchange, symbol, interval, open_time, open, high, low, close, volume
             FROM candles
             WHERE exchange = $1 AND symbol = $2 AND interval = $3
             ORDER BY open_time ASC",
            exchange,
            symbol,
            interval,
        )
        .fetch_all(self.pool)
        .await
        .map_err(AppError::from)
    }

    pub async fn find_one(
        &self,
        exchange: &str,
        symbol: &str,
        interval: &str,
        open_time: DateTime<Utc>,
    ) -> AppResult<Option<CandleRecord>> {
        sqlx::query_as!(
            CandleRecord,
            "SELECT exchange, symbol, interval, open_time, open, high, low, close, volume
             FROM candles
             WHERE exchange = $1 AND symbol = $2 AND interval = $3 AND open_time = $4",
            exchange,
            symbol,
            interval,
            open_time,
        )
        .fetch_optional(self.pool)
        .await
        .map_err(AppError::from)
    }

    pub async fn delete_by_symbol(
        &self,
        exchange: &str,
        symbol: &str,
        interval: &str,
    ) -> AppResult<u64> {
        let result = sqlx::query!(
            "DELETE FROM candles WHERE exchange = $1 AND symbol = $2 AND interval = $3",
            exchange,
            symbol,
            interval,
        )
        .execute(self.pool)
        .await?;
        Ok(result.rows_affected())
    }
}

#[derive(Debug, Clone)]
pub struct RiskEventRepository<'a> {
    pool: &'a PgPool,
}

impl<'a> RiskEventRepository<'a> {
    pub async fn create(&self, input: &NewRiskEvent) -> AppResult<RiskEventRecord> {
        let row = sqlx::query!(
            "INSERT INTO risk_events (
                bot_id, user_id, rule, value, threshold, action, detail, occurred_at
             )
             VALUES ($1, $2, $3, $4, $5, $6, $7, COALESCE($8, NOW()))
             RETURNING
                id, bot_id, user_id, rule, value, threshold, action,
                detail as \"detail: Json<Value>\", occurred_at",
            input.bot_id,
            input.user_id,
            &input.rule,
            input.value.as_ref(),
            input.threshold.as_ref(),
            &input.action,
            input.detail.as_ref().map(Json) as _,
            input.occurred_at,
        )
        .fetch_one(self.pool)
        .await?;

        Ok(RiskEventRow {
            id: row.id,
            bot_id: row.bot_id,
            user_id: row.user_id,
            rule: row.rule,
            value: row.value,
            threshold: row.threshold,
            action: row.action,
            detail: row.detail,
            occurred_at: row.occurred_at,
        }
        .into())
    }

    pub async fn list_by_bot(&self, bot_id: Uuid) -> AppResult<Vec<RiskEventRecord>> {
        let rows = sqlx::query!(
            "SELECT
                id, bot_id, user_id, rule, value, threshold, action,
                detail as \"detail: Json<Value>\", occurred_at
             FROM risk_events
             WHERE bot_id = $1
             ORDER BY occurred_at ASC",
            bot_id,
        )
        .fetch_all(self.pool)
        .await?;

        Ok(rows
            .into_iter()
            .map(|row| RiskEventRow {
                id: row.id,
                bot_id: row.bot_id,
                user_id: row.user_id,
                rule: row.rule,
                value: row.value,
                threshold: row.threshold,
                action: row.action,
                detail: row.detail,
                occurred_at: row.occurred_at,
            })
            .map(Into::into)
            .collect())
    }

    pub async fn find_by_id(&self, id: Uuid) -> AppResult<Option<RiskEventRecord>> {
        let row = sqlx::query!(
            "SELECT
                id, bot_id, user_id, rule, value, threshold, action,
                detail as \"detail: Json<Value>\", occurred_at
             FROM risk_events
             WHERE id = $1",
            id,
        )
        .fetch_optional(self.pool)
        .await?;

        Ok(row.map(|row| {
            RiskEventRow {
                id: row.id,
                bot_id: row.bot_id,
                user_id: row.user_id,
                rule: row.rule,
                value: row.value,
                threshold: row.threshold,
                action: row.action,
                detail: row.detail,
                occurred_at: row.occurred_at,
            }
            .into()
        }))
    }

    pub async fn delete(&self, id: Uuid) -> AppResult<bool> {
        let result = sqlx::query!("DELETE FROM risk_events WHERE id = $1", id)
            .execute(self.pool)
            .await?;
        Ok(result.rows_affected() > 0)
    }

    pub async fn delete_by_bot(&self, bot_id: Uuid) -> AppResult<u64> {
        let result = sqlx::query!("DELETE FROM risk_events WHERE bot_id = $1", bot_id)
            .execute(self.pool)
            .await?;
        Ok(result.rows_affected())
    }
}

#[derive(Debug, Clone)]
pub struct AuditLogRepository<'a> {
    pool: &'a PgPool,
}

impl<'a> AuditLogRepository<'a> {
    pub async fn create(&self, input: &NewAuditLog) -> AppResult<AuditLogRecord> {
        let row = sqlx::query!(
            "INSERT INTO audit_log (
                user_id, action, resource, resource_id, ip_address, user_agent, detail
             )
             VALUES ($1, $2, $3, $4, NULLIF($5, '')::inet, $6, $7)
             RETURNING
                id, user_id, action, resource, resource_id, host(ip_address) as \"ip_address?\",
                user_agent, detail as \"detail: Json<Value>\", created_at",
            input.user_id,
            &input.action,
            input.resource.as_deref(),
            input.resource_id,
            input.ip_address.as_deref().unwrap_or(""),
            input.user_agent.as_deref(),
            input.detail.as_ref().map(Json) as _,
        )
        .fetch_one(self.pool)
        .await?;

        Ok(AuditLogRow {
            id: row.id,
            user_id: row.user_id,
            action: row.action,
            resource: row.resource,
            resource_id: row.resource_id,
            ip_address: row.ip_address,
            user_agent: row.user_agent,
            detail: row.detail,
            created_at: row.created_at,
        }
        .into())
    }

    pub async fn list_by_user(&self, user_id: Uuid) -> AppResult<Vec<AuditLogRecord>> {
        let rows = sqlx::query!(
            "SELECT
                id, user_id, action, resource, resource_id, host(ip_address) as \"ip_address?\",
                user_agent, detail as \"detail: Json<Value>\", created_at
             FROM audit_log
             WHERE user_id = $1
             ORDER BY created_at ASC",
            user_id,
        )
        .fetch_all(self.pool)
        .await?;

        Ok(rows
            .into_iter()
            .map(|row| AuditLogRow {
                id: row.id,
                user_id: row.user_id,
                action: row.action,
                resource: row.resource,
                resource_id: row.resource_id,
                ip_address: row.ip_address,
                user_agent: row.user_agent,
                detail: row.detail,
                created_at: row.created_at,
            })
            .map(Into::into)
            .collect())
    }

    pub async fn find_by_id(&self, id: Uuid) -> AppResult<Option<AuditLogRecord>> {
        let row = sqlx::query!(
            "SELECT
                id, user_id, action, resource, resource_id, host(ip_address) as \"ip_address?\",
                user_agent, detail as \"detail: Json<Value>\", created_at
             FROM audit_log
             WHERE id = $1",
            id,
        )
        .fetch_optional(self.pool)
        .await?;

        Ok(row.map(|row| {
            AuditLogRow {
                id: row.id,
                user_id: row.user_id,
                action: row.action,
                resource: row.resource,
                resource_id: row.resource_id,
                ip_address: row.ip_address,
                user_agent: row.user_agent,
                detail: row.detail,
                created_at: row.created_at,
            }
            .into()
        }))
    }
}

#[derive(Debug, Clone)]
pub struct AdminUserRepository<'a> {
    pool: &'a PgPool,
}

impl<'a> AdminUserRepository<'a> {
    pub async fn create(&self, input: &NewAdminUser) -> AppResult<AdminUserRecord> {
        sqlx::query_as!(
            AdminUserRecord,
            "INSERT INTO admin_users (username, email, password_hash, role, is_active)
             VALUES ($1, $2, $3, $4, $5)
             RETURNING
                id, username, email, password_hash, role, is_active, last_login_at, created_at",
            &input.username,
            &input.email,
            &input.password_hash,
            &input.role,
            input.is_active,
        )
        .fetch_one(self.pool)
        .await
        .map_err(AppError::from)
    }

    pub async fn find_by_username(&self, username: &str) -> AppResult<Option<AdminUserRecord>> {
        sqlx::query_as!(
            AdminUserRecord,
            "SELECT
                id, username, email, password_hash, role, is_active, last_login_at, created_at
             FROM admin_users
             WHERE username = $1",
            username,
        )
        .fetch_optional(self.pool)
        .await
        .map_err(AppError::from)
    }

    pub async fn find_by_id(&self, id: Uuid) -> AppResult<Option<AdminUserRecord>> {
        sqlx::query_as!(
            AdminUserRecord,
            "SELECT
                id, username, email, password_hash, role, is_active, last_login_at, created_at
             FROM admin_users
             WHERE id = $1",
            id,
        )
        .fetch_optional(self.pool)
        .await
        .map_err(AppError::from)
    }

    pub async fn update_last_login(&self, id: Uuid) -> AppResult<AdminUserRecord> {
        sqlx::query_as!(
            AdminUserRecord,
            "UPDATE admin_users
             SET last_login_at = NOW()
             WHERE id = $1
             RETURNING
                id, username, email, password_hash, role, is_active, last_login_at, created_at",
            id,
        )
        .fetch_one(self.pool)
        .await
        .map_err(AppError::from)
    }

    pub async fn update_active(&self, id: Uuid, is_active: bool) -> AppResult<AdminUserRecord> {
        sqlx::query_as!(
            AdminUserRecord,
            "UPDATE admin_users
             SET is_active = $2
             WHERE id = $1
             RETURNING
                id, username, email, password_hash, role, is_active, last_login_at, created_at",
            id,
            is_active,
        )
        .fetch_one(self.pool)
        .await
        .map_err(AppError::from)
    }

    pub async fn delete(&self, id: Uuid) -> AppResult<bool> {
        let result = sqlx::query!("DELETE FROM admin_users WHERE id = $1", id)
            .execute(self.pool)
            .await?;
        Ok(result.rows_affected() > 0)
    }
}

#[derive(Debug, Clone)]
pub struct SystemSettingRepository<'a> {
    pool: &'a PgPool,
}

impl<'a> SystemSettingRepository<'a> {
    pub async fn upsert(&self, input: &NewSystemSetting) -> AppResult<SystemSettingRecord> {
        sqlx::query_as!(
            SystemSettingRecord,
            "INSERT INTO system_settings (key, value, description, updated_by)
             VALUES ($1, $2, $3, $4)
             ON CONFLICT (key) DO UPDATE
             SET
                value = EXCLUDED.value,
                description = EXCLUDED.description,
                updated_by = EXCLUDED.updated_by,
                updated_at = NOW()
             RETURNING key, value, description, updated_by, updated_at",
            &input.key,
            &input.value,
            input.description.as_deref(),
            input.updated_by,
        )
        .fetch_one(self.pool)
        .await
        .map_err(AppError::from)
    }

    pub async fn find_by_key(&self, key: &str) -> AppResult<Option<SystemSettingRecord>> {
        sqlx::query_as!(
            SystemSettingRecord,
            "SELECT key, value, description, updated_by, updated_at
             FROM system_settings
             WHERE key = $1",
            key,
        )
        .fetch_optional(self.pool)
        .await
        .map_err(AppError::from)
    }

    pub async fn delete(&self, key: &str) -> AppResult<bool> {
        let result = sqlx::query!("DELETE FROM system_settings WHERE key = $1", key)
            .execute(self.pool)
            .await?;
        Ok(result.rows_affected() > 0)
    }
}

#[derive(Debug, Clone)]
pub struct InvoiceTypeRepository<'a> {
    pool: &'a PgPool,
}

impl<'a> InvoiceTypeRepository<'a> {
    pub async fn create(&self, input: &NewInvoiceType) -> AppResult<InvoiceTypeRecord> {
        sqlx::query_as!(
            InvoiceTypeRecord,
            "INSERT INTO invoice_types (code, name, description, is_active)
             VALUES ($1, $2, $3, $4)
             RETURNING id, code, name, description, is_active, created_at",
            &input.code,
            &input.name,
            input.description.as_deref(),
            input.is_active,
        )
        .fetch_one(self.pool)
        .await
        .map_err(AppError::from)
    }

    pub async fn find_by_id(&self, id: Uuid) -> AppResult<Option<InvoiceTypeRecord>> {
        sqlx::query_as!(
            InvoiceTypeRecord,
            "SELECT id, code, name, description, is_active, created_at
             FROM invoice_types
             WHERE id = $1",
            id,
        )
        .fetch_optional(self.pool)
        .await
        .map_err(AppError::from)
    }

    pub async fn find_by_code(&self, code: &str) -> AppResult<Option<InvoiceTypeRecord>> {
        sqlx::query_as!(
            InvoiceTypeRecord,
            "SELECT id, code, name, description, is_active, created_at
             FROM invoice_types
             WHERE code = $1",
            code,
        )
        .fetch_optional(self.pool)
        .await
        .map_err(AppError::from)
    }

    pub async fn list_active(&self) -> AppResult<Vec<InvoiceTypeRecord>> {
        sqlx::query_as!(
            InvoiceTypeRecord,
            "SELECT id, code, name, description, is_active, created_at
             FROM invoice_types
             WHERE is_active = TRUE
             ORDER BY code ASC",
        )
        .fetch_all(self.pool)
        .await
        .map_err(AppError::from)
    }

    pub async fn delete(&self, id: Uuid) -> AppResult<bool> {
        let result = sqlx::query!("DELETE FROM invoice_types WHERE id = $1", id)
            .execute(self.pool)
            .await?;
        Ok(result.rows_affected() > 0)
    }
}

#[derive(Debug, Clone)]
pub struct InvoiceRepository<'a> {
    pool: &'a PgPool,
}

impl<'a> InvoiceRepository<'a> {
    pub async fn create(&self, input: &NewInvoice) -> AppResult<InvoiceRecord> {
        let row = sqlx::query!(
            "INSERT INTO invoices (
                invoice_number, user_id, invoice_type_id, chain, network, amount_usdt,
                wallet_index, wallet_address, status, description, due_at, paid_at,
                expired_at, metadata, created_by_admin
             )
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
             RETURNING
                id, invoice_number, user_id, invoice_type_id, chain, network, amount_usdt,
                wallet_index, wallet_address, status, description, due_at, paid_at,
                expired_at, metadata as \"metadata: Json<Value>\", created_by_admin,
                created_at, updated_at",
            &input.invoice_number,
            input.user_id,
            input.invoice_type_id,
            &input.chain,
            &input.network,
            &input.amount_usdt,
            input.wallet_index,
            &input.wallet_address,
            &input.status,
            input.description.as_deref(),
            input.due_at,
            input.paid_at,
            input.expired_at,
            input.metadata.as_ref().map(Json) as _,
            input.created_by_admin,
        )
        .fetch_one(self.pool)
        .await?;

        Ok(InvoiceRow {
            id: row.id,
            invoice_number: row.invoice_number,
            user_id: row.user_id,
            invoice_type_id: row.invoice_type_id,
            chain: row.chain,
            network: row.network,
            amount_usdt: row.amount_usdt,
            wallet_index: row.wallet_index,
            wallet_address: row.wallet_address,
            status: row.status,
            description: row.description,
            due_at: row.due_at,
            paid_at: row.paid_at,
            expired_at: row.expired_at,
            metadata: row.metadata,
            created_by_admin: row.created_by_admin,
            created_at: row.created_at,
            updated_at: row.updated_at,
        }
        .into())
    }

    pub async fn find_by_id(&self, id: Uuid) -> AppResult<Option<InvoiceRecord>> {
        let row = sqlx::query!(
            "SELECT
                id, invoice_number, user_id, invoice_type_id, chain, network, amount_usdt,
                wallet_index, wallet_address, status, description, due_at, paid_at,
                expired_at, metadata as \"metadata: Json<Value>\", created_by_admin,
                created_at, updated_at
             FROM invoices
             WHERE id = $1",
            id,
        )
        .fetch_optional(self.pool)
        .await?;

        Ok(row.map(|row| {
            InvoiceRow {
                id: row.id,
                invoice_number: row.invoice_number,
                user_id: row.user_id,
                invoice_type_id: row.invoice_type_id,
                chain: row.chain,
                network: row.network,
                amount_usdt: row.amount_usdt,
                wallet_index: row.wallet_index,
                wallet_address: row.wallet_address,
                status: row.status,
                description: row.description,
                due_at: row.due_at,
                paid_at: row.paid_at,
                expired_at: row.expired_at,
                metadata: row.metadata,
                created_by_admin: row.created_by_admin,
                created_at: row.created_at,
                updated_at: row.updated_at,
            }
            .into()
        }))
    }

    pub async fn update_status(
        &self,
        id: Uuid,
        status: &str,
        paid_at: Option<DateTime<Utc>>,
        expired_at: Option<DateTime<Utc>>,
    ) -> AppResult<InvoiceRecord> {
        let row = sqlx::query!(
            "UPDATE invoices
             SET status = $2, paid_at = $3, expired_at = $4, updated_at = NOW()
             WHERE id = $1
             RETURNING
                id, invoice_number, user_id, invoice_type_id, chain, network, amount_usdt,
                wallet_index, wallet_address, status, description, due_at, paid_at,
                expired_at, metadata as \"metadata: Json<Value>\", created_by_admin,
                created_at, updated_at",
            id,
            status,
            paid_at,
            expired_at,
        )
        .fetch_one(self.pool)
        .await?;

        Ok(InvoiceRow {
            id: row.id,
            invoice_number: row.invoice_number,
            user_id: row.user_id,
            invoice_type_id: row.invoice_type_id,
            chain: row.chain,
            network: row.network,
            amount_usdt: row.amount_usdt,
            wallet_index: row.wallet_index,
            wallet_address: row.wallet_address,
            status: row.status,
            description: row.description,
            due_at: row.due_at,
            paid_at: row.paid_at,
            expired_at: row.expired_at,
            metadata: row.metadata,
            created_by_admin: row.created_by_admin,
            created_at: row.created_at,
            updated_at: row.updated_at,
        }
        .into())
    }

    pub async fn delete(&self, id: Uuid) -> AppResult<bool> {
        let result = sqlx::query!("DELETE FROM invoices WHERE id = $1", id)
            .execute(self.pool)
            .await?;
        Ok(result.rows_affected() > 0)
    }
}

#[derive(Debug, Clone)]
pub struct PaymentRepository<'a> {
    pool: &'a PgPool,
}

impl<'a> PaymentRepository<'a> {
    pub async fn create(&self, input: &NewPayment) -> AppResult<PaymentRecord> {
        sqlx::query_as!(
            PaymentRecord,
            "INSERT INTO payments (
                invoice_id, chain, network, tx_hash, block_number, block_hash, from_address,
                to_address, token_address, amount_raw, amount_usdt, confirmations,
                required_confirmations, status, detected_at, confirmed_at
             )
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, COALESCE($15, NOW()), $16)
             RETURNING
                id, invoice_id, chain, network, tx_hash, block_number, block_hash, from_address,
                to_address, token_address, amount_raw, amount_usdt, confirmations,
                required_confirmations, status, detected_at, confirmed_at",
            input.invoice_id,
            &input.chain,
            &input.network,
            &input.tx_hash,
            input.block_number,
            input.block_hash.as_deref(),
            &input.from_address,
            &input.to_address,
            &input.token_address,
            &input.amount_raw,
            &input.amount_usdt,
            input.confirmations,
            input.required_confirmations,
            &input.status,
            input.detected_at,
            input.confirmed_at,
        )
        .fetch_one(self.pool)
        .await
        .map_err(AppError::from)
    }

    pub async fn list_by_invoice(&self, invoice_id: Uuid) -> AppResult<Vec<PaymentRecord>> {
        sqlx::query_as!(
            PaymentRecord,
            "SELECT
                id, invoice_id, chain, network, tx_hash, block_number, block_hash, from_address,
                to_address, token_address, amount_raw, amount_usdt, confirmations,
                required_confirmations, status, detected_at, confirmed_at
             FROM payments
             WHERE invoice_id = $1
             ORDER BY detected_at ASC",
            invoice_id,
        )
        .fetch_all(self.pool)
        .await
        .map_err(AppError::from)
    }

    pub async fn find_by_id(&self, id: Uuid) -> AppResult<Option<PaymentRecord>> {
        sqlx::query_as!(
            PaymentRecord,
            "SELECT
                id, invoice_id, chain, network, tx_hash, block_number, block_hash, from_address,
                to_address, token_address, amount_raw, amount_usdt, confirmations,
                required_confirmations, status, detected_at, confirmed_at
             FROM payments
             WHERE id = $1",
            id,
        )
        .fetch_optional(self.pool)
        .await
        .map_err(AppError::from)
    }

    pub async fn delete(&self, id: Uuid) -> AppResult<bool> {
        let result = sqlx::query!("DELETE FROM payments WHERE id = $1", id)
            .execute(self.pool)
            .await?;
        Ok(result.rows_affected() > 0)
    }

    pub async fn delete_by_invoice(&self, invoice_id: Uuid) -> AppResult<u64> {
        let result = sqlx::query!("DELETE FROM payments WHERE invoice_id = $1", invoice_id)
            .execute(self.pool)
            .await?;
        Ok(result.rows_affected())
    }
}

#[derive(Debug, Clone)]
pub struct PaymentScanCheckpointRepository<'a> {
    pool: &'a PgPool,
}

impl<'a> PaymentScanCheckpointRepository<'a> {
    pub async fn upsert(
        &self,
        input: &NewPaymentScanCheckpoint,
    ) -> AppResult<PaymentScanCheckpointRecord> {
        sqlx::query_as!(
            PaymentScanCheckpointRecord,
            "INSERT INTO payment_scan_checkpoints (chain, last_block)
             VALUES ($1, $2)
             ON CONFLICT (chain) DO UPDATE
             SET last_block = EXCLUDED.last_block, updated_at = NOW()
             RETURNING chain, last_block, updated_at",
            &input.chain,
            input.last_block,
        )
        .fetch_one(self.pool)
        .await
        .map_err(AppError::from)
    }

    pub async fn find_by_chain(
        &self,
        chain: &str,
    ) -> AppResult<Option<PaymentScanCheckpointRecord>> {
        sqlx::query_as!(
            PaymentScanCheckpointRecord,
            "SELECT chain, last_block, updated_at
             FROM payment_scan_checkpoints
             WHERE chain = $1",
            chain,
        )
        .fetch_optional(self.pool)
        .await
        .map_err(AppError::from)
    }

    pub async fn delete(&self, chain: &str) -> AppResult<bool> {
        let result = sqlx::query!(
            "DELETE FROM payment_scan_checkpoints WHERE chain = $1",
            chain
        )
        .execute(self.pool)
        .await?;
        Ok(result.rows_affected() > 0)
    }
}

#[cfg(test)]
mod tests {
    use std::{path::PathBuf, process::Command, time::Duration};

    use chrono::Utc;
    use rust_decimal::Decimal;
    use serde_json::json;

    use super::{
        Database, NewAdminUser, NewAuditLog, NewBot, NewCandle, NewExchangeKey, NewInvoice,
        NewInvoiceType, NewPayment, NewPaymentScanCheckpoint, NewPnlSnapshot, NewRiskEvent,
        NewSystemSetting, NewTrade, NewUser,
    };

    #[tokio::test]
    #[ignore = "requires docker compose postgres service"]
    async fn repositories_crud_work_with_real_postgres() {
        ensure_postgres_container();
        let database = wait_for_database().await;
        assert!(
            database
                .tables_exist()
                .await
                .expect("schema check should work")
        );

        let users = database.users();
        let exchange_keys = database.exchange_keys();
        let bots = database.bots();

        let user = users
            .create(&NewUser {
                email: format!("user-{}@example.com", uuid::Uuid::new_v4()),
                password_hash: "argon2-hash".to_string(),
            })
            .await
            .expect("user create should work");

        let found_user = users
            .find_by_email(&user.email)
            .await
            .expect("find by email should work")
            .expect("user should exist");
        assert_eq!(found_user.id, user.id);

        let updated_user = users
            .update_active(user.id, false)
            .await
            .expect("user update should work");
        assert!(!updated_user.is_active);

        let exchange_key = exchange_keys
            .create(&NewExchangeKey {
                user_id: user.id,
                exchange: "binance".to_string(),
                label: format!("key-{}", uuid::Uuid::new_v4()),
                api_key_enc: "encrypted-key".to_string(),
                api_secret_enc: "encrypted-secret".to_string(),
                is_testnet: true,
            })
            .await
            .expect("exchange key create should work");

        let listed_keys = exchange_keys
            .list_by_user(user.id)
            .await
            .expect("list keys should work");
        assert_eq!(listed_keys.len(), 1);
        assert_eq!(listed_keys[0].id, exchange_key.id);

        let bot = bots
            .create(&NewBot {
                user_id: user.id,
                exchange_key_id: exchange_key.id,
                name: format!("bot-{}", uuid::Uuid::new_v4()),
                exchange: "binance".to_string(),
                symbol: "BTCUSDT".to_string(),
                strategy: "grid".to_string(),
                config: json!({ "grid_levels": 10 }),
                risk_config: json!({ "max_drawdown_pct": 20 }),
                status: "stopped".to_string(),
            })
            .await
            .expect("bot create should work");

        let listed_bots = bots
            .list_by_user(user.id)
            .await
            .expect("list bots should work");
        assert_eq!(listed_bots.len(), 1);
        assert_eq!(listed_bots[0].id, bot.id);

        let updated_bot = bots
            .update_status(bot.id, "running")
            .await
            .expect("bot update should work");
        assert_eq!(updated_bot.status, "running");

        let fetched_bot = bots
            .find_by_id(bot.id)
            .await
            .expect("find bot should work")
            .expect("bot should exist");
        assert_eq!(fetched_bot.id, bot.id);

        assert!(bots.delete(bot.id).await.expect("bot delete should work"));
        assert!(
            exchange_keys
                .delete(exchange_key.id)
                .await
                .expect("exchange key delete should work")
        );
        assert!(
            users
                .delete(user.id)
                .await
                .expect("user delete should work")
        );
    }

    #[tokio::test]
    #[ignore = "requires docker compose postgres service"]
    async fn market_and_risk_repositories_work_with_real_postgres() {
        ensure_postgres_container();
        let database = wait_for_database().await;

        let users = database.users();
        let exchange_keys = database.exchange_keys();
        let bots = database.bots();
        let trades = database.trades();
        let pnl_snapshots = database.pnl_snapshots();
        let candles = database.candles();
        let risk_events = database.risk_events();

        let user = users
            .create(&NewUser {
                email: format!("market-{}@example.com", uuid::Uuid::new_v4()),
                password_hash: "argon2-hash".to_string(),
            })
            .await
            .expect("user create should work");

        let exchange_key = exchange_keys
            .create(&NewExchangeKey {
                user_id: user.id,
                exchange: "binance".to_string(),
                label: format!("market-key-{}", uuid::Uuid::new_v4()),
                api_key_enc: "encrypted-key".to_string(),
                api_secret_enc: "encrypted-secret".to_string(),
                is_testnet: true,
            })
            .await
            .expect("exchange key create should work");

        let bot = bots
            .create(&NewBot {
                user_id: user.id,
                exchange_key_id: exchange_key.id,
                name: format!("market-bot-{}", uuid::Uuid::new_v4()),
                exchange: "binance".to_string(),
                symbol: "BTCUSDT".to_string(),
                strategy: "grid".to_string(),
                config: json!({ "grid_levels": 10 }),
                risk_config: json!({ "max_drawdown_pct": 20 }),
                status: "stopped".to_string(),
            })
            .await
            .expect("bot create should work");

        let trade = trades
            .create(&NewTrade {
                bot_id: bot.id,
                user_id: user.id,
                exchange: "binance".to_string(),
                symbol: "BTCUSDT".to_string(),
                order_id: format!("order-{}", uuid::Uuid::new_v4()),
                side: "buy".to_string(),
                qty: bd(1),
                price: bd(100_000),
                fee: bd(5),
                fee_asset: "USDT".to_string(),
                realized_pnl: Some(bd(10)),
                strategy: "grid".to_string(),
                executed_at: Utc::now(),
            })
            .await
            .expect("trade create should work");
        assert_eq!(
            trades.list_by_bot(bot.id).await.expect("list trades").len(),
            1
        );

        let snapshot = pnl_snapshots
            .create(&NewPnlSnapshot {
                bot_id: bot.id,
                user_id: user.id,
                equity: bd(1_500),
                unrealized_pnl: bd(150),
                realized_pnl: bd(75),
                drawdown_pct: bd(3),
                snapshot_at: Utc::now(),
            })
            .await
            .expect("snapshot create should work");
        assert_eq!(
            pnl_snapshots
                .list_by_bot(bot.id)
                .await
                .expect("list snapshots")
                .len(),
            1
        );

        let candle = candles
            .upsert(&NewCandle {
                exchange: "binance".to_string(),
                symbol: format!("BTCUSDT-{}", uuid::Uuid::new_v4()),
                interval: "1m".to_string(),
                open_time: Utc::now(),
                open: bd(100_000),
                high: bd(101_000),
                low: bd(99_000),
                close: bd(100_500),
                volume: bd(20),
            })
            .await
            .expect("candle upsert should work");
        assert_eq!(
            candles
                .list_by_symbol(&candle.exchange, &candle.symbol, &candle.interval)
                .await
                .expect("list candles")
                .len(),
            1
        );

        let risk_event = risk_events
            .create(&NewRiskEvent {
                bot_id: bot.id,
                user_id: user.id,
                rule: "drawdown".to_string(),
                value: Some(bd(30)),
                threshold: Some(bd(20)),
                action: "pause_bot".to_string(),
                detail: Some(json!({ "reason": "breach" })),
                occurred_at: Some(Utc::now()),
            })
            .await
            .expect("risk event create should work");
        assert_eq!(
            risk_events
                .list_by_bot(bot.id)
                .await
                .expect("list risk events")
                .len(),
            1
        );

        assert_eq!(trade.bot_id, bot.id);
        assert_eq!(snapshot.bot_id, bot.id);
        assert_eq!(risk_event.bot_id, bot.id);

        let _ = risk_events
            .delete_by_bot(bot.id)
            .await
            .expect("cleanup risk events");
        let _ = pnl_snapshots
            .delete_by_bot(bot.id)
            .await
            .expect("cleanup snapshots");
        let _ = trades.delete_by_bot(bot.id).await.expect("cleanup trades");
        let _ = candles
            .delete_by_symbol(&candle.exchange, &candle.symbol, &candle.interval)
            .await
            .expect("cleanup candles");
        assert!(bots.delete(bot.id).await.expect("cleanup bot"));
        assert!(
            exchange_keys
                .delete(exchange_key.id)
                .await
                .expect("cleanup key")
        );
        assert!(users.delete(user.id).await.expect("cleanup user"));
    }

    #[tokio::test]
    #[ignore = "requires docker compose postgres service"]
    async fn invoice_and_payment_repositories_work_with_real_postgres() {
        ensure_postgres_container();
        let database = wait_for_database().await;

        let users = database.users();
        let invoice_types = database.invoice_types();
        let invoices = database.invoices();
        let payments = database.payments();
        let checkpoints = database.payment_scan_checkpoints();

        let user = users
            .create(&NewUser {
                email: format!("billing-{}@example.com", uuid::Uuid::new_v4()),
                password_hash: "argon2-hash".to_string(),
            })
            .await
            .expect("user create should work");

        let invoice_type = invoice_types
            .find_by_code("TOP_UP")
            .await
            .expect("invoice type lookup should work")
            .expect("TOP_UP should exist");

        let invoice = invoices
            .create(&NewInvoice {
                invoice_number: format!("INV-{}", uuid::Uuid::new_v4()),
                user_id: user.id,
                invoice_type_id: invoice_type.id,
                chain: "trx".to_string(),
                network: "testnet".to_string(),
                amount_usdt: bd(250),
                wallet_index: i64::from(rand::random::<u16>()),
                wallet_address: format!("T{}", uuid::Uuid::new_v4().simple()),
                status: "pending".to_string(),
                description: Some("top up".to_string()),
                due_at: Utc::now(),
                paid_at: None,
                expired_at: None,
                metadata: Some(json!({ "source": "test" })),
                created_by_admin: None,
            })
            .await
            .expect("invoice create should work");

        let payment = payments
            .create(&NewPayment {
                invoice_id: invoice.id,
                chain: "trx".to_string(),
                network: "testnet".to_string(),
                tx_hash: format!("tx-{}", uuid::Uuid::new_v4()),
                block_number: 12_345,
                block_hash: Some(format!("block-{}", uuid::Uuid::new_v4())),
                from_address: "from-address".to_string(),
                to_address: invoice.wallet_address.clone(),
                token_address: "USDT-TOKEN".to_string(),
                amount_raw: "250000000".to_string(),
                amount_usdt: bd(250),
                confirmations: 1,
                required_confirmations: 1,
                status: "confirming".to_string(),
                detected_at: Some(Utc::now()),
                confirmed_at: None,
            })
            .await
            .expect("payment create should work");

        let checkpoint = checkpoints
            .upsert(&NewPaymentScanCheckpoint {
                chain: "trx".to_string(),
                last_block: 12_345,
            })
            .await
            .expect("checkpoint upsert should work");

        let updated_invoice = invoices
            .update_status(invoice.id, "paid", Some(Utc::now()), None)
            .await
            .expect("invoice update should work");

        assert_eq!(updated_invoice.status, "paid");
        assert_eq!(
            payments
                .list_by_invoice(invoice.id)
                .await
                .expect("list payments")
                .len(),
            1
        );
        assert_eq!(
            checkpoints
                .find_by_chain("trx")
                .await
                .expect("find checkpoint")
                .expect("checkpoint should exist")
                .last_block,
            checkpoint.last_block
        );
        assert_eq!(payment.invoice_id, invoice.id);

        let _ = payments
            .delete_by_invoice(invoice.id)
            .await
            .expect("cleanup payments");
        assert!(invoices.delete(invoice.id).await.expect("cleanup invoice"));
        assert!(users.delete(user.id).await.expect("cleanup user"));
    }

    #[tokio::test]
    #[ignore = "requires docker compose postgres service"]
    async fn admin_and_system_repositories_work_with_real_postgres() {
        ensure_postgres_container();
        let database = wait_for_database().await;

        let admin_users = database.admin_users();
        let system_settings = database.system_settings();
        let audit_logs = database.audit_logs();

        let admin = admin_users
            .create(&NewAdminUser {
                username: format!("admin_{}", uuid::Uuid::new_v4().simple()),
                email: format!("admin-{}@example.com", uuid::Uuid::new_v4()),
                password_hash: "argon2-admin".to_string(),
                role: "super_admin".to_string(),
                is_active: true,
            })
            .await
            .expect("admin create should work");

        let found_admin = admin_users
            .find_by_username(&admin.username)
            .await
            .expect("find admin should work")
            .expect("admin should exist");
        assert_eq!(found_admin.id, admin.id);

        let logged_in_admin = admin_users
            .update_last_login(admin.id)
            .await
            .expect("update last login should work");
        assert!(logged_in_admin.last_login_at.is_some());

        let setting_key = format!("feature_flag_{}", uuid::Uuid::new_v4().simple());
        let setting = system_settings
            .upsert(&NewSystemSetting {
                key: setting_key.clone(),
                value: "enabled".to_string(),
                description: Some("temporary test flag".to_string()),
                updated_by: Some(admin.id),
            })
            .await
            .expect("setting upsert should work");

        let fetched_setting = system_settings
            .find_by_key(&setting_key)
            .await
            .expect("find setting should work")
            .expect("setting should exist");
        assert_eq!(fetched_setting.key, setting.key);
        assert_eq!(fetched_setting.updated_by, Some(admin.id));

        let audit = audit_logs
            .create(&NewAuditLog {
                user_id: Some(admin.id),
                action: "update_setting".to_string(),
                resource: Some("system_settings".to_string()),
                resource_id: None,
                ip_address: Some("127.0.0.1".to_string()),
                user_agent: Some("integration-test".to_string()),
                detail: Some(json!({ "key": setting_key })),
            })
            .await
            .expect("audit create should work");

        let audit_logs_for_admin = audit_logs
            .list_by_user(admin.id)
            .await
            .expect("list audit logs should work");
        assert!(!audit_logs_for_admin.is_empty());
        assert_eq!(audit.user_id, Some(admin.id));

        sqlx::query!("DELETE FROM system_settings WHERE key = $1", setting.key)
            .execute(database.pool())
            .await
            .expect("cleanup setting should work");
        assert!(admin_users.delete(admin.id).await.expect("cleanup admin"));
    }

    #[tokio::test]
    #[ignore = "requires docker compose postgres service"]
    async fn dev_postgres_contains_tables_hypertables_and_seed_data() {
        ensure_postgres_container();
        let database = wait_for_database().await;

        let table_count = sqlx::query!(
            "SELECT COUNT(*) AS \"count!\"
             FROM information_schema.tables
             WHERE table_schema = 'public'
               AND table_name IN (
                 'users', 'exchange_keys', 'bots', 'trades', 'pnl_snapshots',
                 'candles', 'risk_events', 'audit_log', 'admin_users',
                 'system_settings', 'invoice_types', 'invoices',
                 'payments', 'payment_scan_checkpoints'
               )",
        )
        .fetch_one(database.pool())
        .await
        .expect("table introspection should work");
        assert_eq!(table_count.count, 14);

        let hypertable_count = sqlx::query!(
            "SELECT COUNT(*) AS \"count!\"
             FROM timescaledb_information.hypertables
             WHERE hypertable_schema = 'public'
               AND hypertable_name IN ('trades', 'pnl_snapshots', 'candles')",
        )
        .fetch_one(database.pool())
        .await
        .expect("hypertable introspection should work");
        assert_eq!(hypertable_count.count, 3);

        let invoice_type_count = sqlx::query!("SELECT COUNT(*) AS \"count!\" FROM invoice_types")
            .fetch_one(database.pool())
            .await
            .expect("seed lookup should work");
        assert!(invoice_type_count.count >= 6);
    }

    #[tokio::test]
    #[ignore = "requires docker compose postgres service"]
    async fn timescaledb_hypertables_support_bulk_insert_and_range_query_performance() {
        ensure_postgres_container();
        let database = wait_for_database().await;

        let symbol = format!("PERF{}", uuid::Uuid::new_v4().simple());
        let started = std::time::Instant::now();

        sqlx::query!(
            "INSERT INTO candles (exchange, symbol, interval, open_time, open, high, low, close, volume)
             SELECT
                'binance',
                $1,
                '1m',
                NOW() - make_interval(mins => gs::int),
                100::numeric,
                101::numeric,
                99::numeric,
                100.5::numeric,
                10::numeric
             FROM generate_series(1, 1000) AS gs",
            &symbol,
        )
        .execute(database.pool())
        .await
        .expect("bulk insert into candles should work");
        let insert_elapsed = started.elapsed();

        let query_started = std::time::Instant::now();
        let row = sqlx::query!(
            "SELECT COUNT(*) AS \"count!\", MAX(close) AS \"max_close!\"
             FROM candles
             WHERE exchange = 'binance'
               AND symbol = $1
               AND interval = '1m'",
            &symbol,
        )
        .fetch_one(database.pool())
        .await
        .expect("range query should work");
        let query_elapsed = query_started.elapsed();

        assert_eq!(row.count, 1000);
        assert_eq!(
            row.max_close,
            Decimal::from_str_exact("100.5").expect("valid decimal")
        );
        assert!(insert_elapsed < Duration::from_secs(5));
        assert!(query_elapsed < Duration::from_secs(2));

        sqlx::query!(
            "DELETE FROM candles WHERE exchange = 'binance' AND symbol = $1",
            &symbol
        )
        .execute(database.pool())
        .await
        .expect("cleanup candles should work");
    }

    #[tokio::test]
    #[ignore = "requires docker compose postgres service"]
    async fn repository_crud_helpers_cover_remaining_find_update_delete_paths() {
        ensure_postgres_container();
        let database = wait_for_database().await;

        let users = database.users();
        let exchange_keys = database.exchange_keys();
        let bots = database.bots();
        let trades = database.trades();
        let pnl_snapshots = database.pnl_snapshots();
        let candles = database.candles();
        let risk_events = database.risk_events();
        let admin_users = database.admin_users();
        let audit_logs = database.audit_logs();
        let system_settings = database.system_settings();
        let invoice_types = database.invoice_types();
        let invoices = database.invoices();
        let payments = database.payments();
        let checkpoints = database.payment_scan_checkpoints();

        let user = users
            .create(&NewUser {
                email: format!("crud-{}@example.com", uuid::Uuid::new_v4()),
                password_hash: "argon2-hash".to_string(),
            })
            .await
            .expect("user create should work");

        let exchange_key = exchange_keys
            .create(&NewExchangeKey {
                user_id: user.id,
                exchange: "binance".to_string(),
                label: format!("crud-key-{}", uuid::Uuid::new_v4()),
                api_key_enc: "enc-key".to_string(),
                api_secret_enc: "enc-secret".to_string(),
                is_testnet: true,
            })
            .await
            .expect("exchange key create should work");

        let bot = bots
            .create(&NewBot {
                user_id: user.id,
                exchange_key_id: exchange_key.id,
                name: format!("crud-bot-{}", uuid::Uuid::new_v4()),
                exchange: "binance".to_string(),
                symbol: "ETHUSDT".to_string(),
                strategy: "dca".to_string(),
                config: json!({ "levels": 3 }),
                risk_config: json!({ "max_drawdown_pct": 15 }),
                status: "stopped".to_string(),
            })
            .await
            .expect("bot create should work");

        let trade = trades
            .create(&NewTrade {
                bot_id: bot.id,
                user_id: user.id,
                exchange: "binance".to_string(),
                symbol: "ETHUSDT".to_string(),
                order_id: format!("crud-order-{}", uuid::Uuid::new_v4()),
                side: "sell".to_string(),
                qty: bd(2),
                price: bd(3000),
                fee: bd(3),
                fee_asset: "USDT".to_string(),
                realized_pnl: Some(bd(20)),
                strategy: "dca".to_string(),
                executed_at: Utc::now(),
            })
            .await
            .expect("trade create should work");
        assert_eq!(
            trades
                .find_by_id(trade.id)
                .await
                .expect("trade lookup should work")
                .expect("trade should exist")
                .id,
            trade.id
        );

        let snapshot = pnl_snapshots
            .create(&NewPnlSnapshot {
                bot_id: bot.id,
                user_id: user.id,
                equity: bd(5000),
                unrealized_pnl: bd(100),
                realized_pnl: bd(200),
                drawdown_pct: bd(4),
                snapshot_at: Utc::now(),
            })
            .await
            .expect("snapshot create should work");
        assert_eq!(
            pnl_snapshots
                .latest_by_bot(bot.id)
                .await
                .expect("latest snapshot should work")
                .expect("snapshot should exist")
                .snapshot_at,
            snapshot.snapshot_at
        );

        let candle = candles
            .upsert(&NewCandle {
                exchange: "binance".to_string(),
                symbol: format!("ETHUSDT-{}", uuid::Uuid::new_v4()),
                interval: "5m".to_string(),
                open_time: Utc::now(),
                open: bd(3000),
                high: bd(3010),
                low: bd(2990),
                close: bd(3005),
                volume: bd(42),
            })
            .await
            .expect("candle upsert should work");
        assert_eq!(
            candles
                .find_one(
                    &candle.exchange,
                    &candle.symbol,
                    &candle.interval,
                    candle.open_time
                )
                .await
                .expect("find candle should work")
                .expect("candle should exist")
                .close,
            candle.close
        );

        let risk_event = risk_events
            .create(&NewRiskEvent {
                bot_id: bot.id,
                user_id: user.id,
                rule: "frequency".to_string(),
                value: Some(bd(11)),
                threshold: Some(bd(10)),
                action: "reject".to_string(),
                detail: Some(json!({ "type": "rate_limit" })),
                occurred_at: Some(Utc::now()),
            })
            .await
            .expect("risk event create should work");
        assert_eq!(
            risk_events
                .find_by_id(risk_event.id)
                .await
                .expect("find risk event should work")
                .expect("risk event should exist")
                .rule,
            "frequency"
        );

        let admin = admin_users
            .create(&NewAdminUser {
                username: format!("crud_admin_{}", uuid::Uuid::new_v4().simple()),
                email: format!("crud-admin-{}@example.com", uuid::Uuid::new_v4()),
                password_hash: "admin-hash".to_string(),
                role: "operator".to_string(),
                is_active: true,
            })
            .await
            .expect("admin create should work");
        assert!(
            !admin_users
                .update_active(admin.id, false)
                .await
                .expect("update admin active should work")
                .is_active
        );
        assert_eq!(
            admin_users
                .find_by_id(admin.id)
                .await
                .expect("find admin by id should work")
                .expect("admin should exist")
                .id,
            admin.id
        );

        let audit = audit_logs
            .create(&NewAuditLog {
                user_id: Some(admin.id),
                action: "toggle_admin".to_string(),
                resource: Some("admin_users".to_string()),
                resource_id: Some(admin.id),
                ip_address: Some("127.0.0.1".to_string()),
                user_agent: Some("crud-test".to_string()),
                detail: Some(json!({ "active": false })),
            })
            .await
            .expect("audit create should work");
        assert_eq!(
            audit_logs
                .find_by_id(audit.id)
                .await
                .expect("find audit should work")
                .expect("audit should exist")
                .action,
            "toggle_admin"
        );

        let setting_key = format!("crud_setting_{}", uuid::Uuid::new_v4().simple());
        assert!(
            system_settings
                .upsert(&NewSystemSetting {
                    key: setting_key.clone(),
                    value: "on".to_string(),
                    description: Some("crud test".to_string()),
                    updated_by: Some(admin.id),
                })
                .await
                .expect("setting upsert should work")
                .updated_by
                .is_some()
        );

        let invoice_type = invoice_types
            .create(&NewInvoiceType {
                code: format!("TEST_{}", uuid::Uuid::new_v4().simple()),
                name: "Temporary Test".to_string(),
                description: Some("ephemeral invoice type".to_string()),
                is_active: true,
            })
            .await
            .expect("invoice type create should work");
        assert_eq!(
            invoice_types
                .find_by_id(invoice_type.id)
                .await
                .expect("find invoice type by id should work")
                .expect("invoice type should exist")
                .code,
            invoice_type.code
        );

        let invoice = invoices
            .create(&NewInvoice {
                invoice_number: format!("CRUD-INV-{}", uuid::Uuid::new_v4()),
                user_id: user.id,
                invoice_type_id: invoice_type.id,
                chain: "trx".to_string(),
                network: "testnet".to_string(),
                amount_usdt: bd(99),
                wallet_index: i64::from(rand::random::<u16>()),
                wallet_address: format!("T{}", uuid::Uuid::new_v4().simple()),
                status: "pending".to_string(),
                description: Some("crud invoice".to_string()),
                due_at: Utc::now(),
                paid_at: None,
                expired_at: None,
                metadata: Some(json!({ "scope": "crud" })),
                created_by_admin: Some(admin.id),
            })
            .await
            .expect("invoice create should work");

        let payment = payments
            .create(&NewPayment {
                invoice_id: invoice.id,
                chain: "trx".to_string(),
                network: "testnet".to_string(),
                tx_hash: format!("crud-tx-{}", uuid::Uuid::new_v4()),
                block_number: 999,
                block_hash: None,
                from_address: "addr-from".to_string(),
                to_address: invoice.wallet_address.clone(),
                token_address: "token".to_string(),
                amount_raw: "99000000".to_string(),
                amount_usdt: bd(99),
                confirmations: 0,
                required_confirmations: 1,
                status: "confirming".to_string(),
                detected_at: Some(Utc::now()),
                confirmed_at: None,
            })
            .await
            .expect("payment create should work");
        assert_eq!(
            payments
                .find_by_id(payment.id)
                .await
                .expect("find payment should work")
                .expect("payment should exist")
                .id,
            payment.id
        );

        let checkpoint = checkpoints
            .upsert(&NewPaymentScanCheckpoint {
                chain: "eth".to_string(),
                last_block: 777,
            })
            .await
            .expect("checkpoint upsert should work");
        assert_eq!(
            checkpoints
                .find_by_chain(&checkpoint.chain)
                .await
                .expect("find checkpoint should work")
                .expect("checkpoint should exist")
                .last_block,
            777
        );

        assert!(
            payments
                .delete(payment.id)
                .await
                .expect("delete payment should work")
        );
        assert!(
            checkpoints
                .delete(&checkpoint.chain)
                .await
                .expect("delete checkpoint should work")
        );
        assert!(
            invoices
                .delete(invoice.id)
                .await
                .expect("delete invoice should work")
        );
        assert!(
            invoice_types
                .delete(invoice_type.id)
                .await
                .expect("delete invoice type should work")
        );
        assert!(
            system_settings
                .delete(&setting_key)
                .await
                .expect("delete setting should work")
        );
        assert!(
            risk_events
                .delete(risk_event.id)
                .await
                .expect("delete risk event should work")
        );
        assert!(
            trades
                .delete(trade.id)
                .await
                .expect("delete trade should work")
        );
        let _ = candles
            .delete_by_symbol(&candle.exchange, &candle.symbol, &candle.interval)
            .await
            .expect("cleanup candles");
        let _ = pnl_snapshots
            .delete_by_bot(bot.id)
            .await
            .expect("cleanup snapshots");
        assert!(
            admin_users
                .delete(admin.id)
                .await
                .expect("delete admin should work")
        );
        assert!(bots.delete(bot.id).await.expect("delete bot should work"));
        assert!(
            exchange_keys
                .delete(exchange_key.id)
                .await
                .expect("delete key should work")
        );
        assert!(
            users
                .delete(user.id)
                .await
                .expect("delete user should work")
        );
    }

    async fn wait_for_database() -> Database {
        let database_url = "postgres://trader:trader_secret@127.0.0.1:5432/trading_platform";
        let mut last_error = None;

        for _attempt in 0..20 {
            match Database::connect(database_url).await {
                Ok(database) => match database.ping().await {
                    Ok(()) => return database,
                    Err(error) => last_error = Some(error.to_string()),
                },
                Err(error) => last_error = Some(error.to_string()),
            }

            tokio::time::sleep(Duration::from_secs(1)).await;
        }

        panic!(
            "postgres did not become ready: {}",
            last_error.unwrap_or_else(|| "unknown error".to_string())
        );
    }

    fn ensure_postgres_container() {
        let workspace_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .expect("shared crate should live in workspace")
            .to_path_buf();

        let status = Command::new("docker")
            .args(["compose", "up", "-d", "postgres"])
            .current_dir(workspace_root)
            .status()
            .expect("docker compose up postgres should execute");

        assert!(
            status.success(),
            "docker compose up postgres should succeed"
        );
    }

    fn bd(value: i64) -> Decimal {
        Decimal::from(value)
    }
}
