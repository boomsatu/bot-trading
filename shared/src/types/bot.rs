use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StrategyKind {
    Grid,
    Dca,
    Scalping,
    Arbitrage,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BotLifecycleStatus {
    Created,
    Configured,
    Running,
    Paused,
    WsWaiting,
    Stopped,
    Error,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BotCommandAction {
    Create,
    Update,
    Start,
    Stop,
    Delete,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BotConfig {
    pub id: Uuid,
    pub user_id: Uuid,
    pub exchange_key_id: Uuid,
    pub name: String,
    pub exchange: String,
    pub symbol: String,
    pub strategy: StrategyKind,
    pub config: Value,
    pub risk_config: Value,
    pub pause_on_ws_disconnect: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BotState {
    pub bot_id: Uuid,
    pub status: BotLifecycleStatus,
    pub position_qty: Decimal,
    pub average_entry_price: Option<Decimal>,
    pub realized_pnl: Decimal,
    pub unrealized_pnl: Decimal,
    pub last_signal: Option<String>,
    pub last_updated_at: DateTime<Utc>,
    pub pending_orders: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BotStatus {
    pub bot_id: Uuid,
    pub status: BotLifecycleStatus,
    pub pnl_today: Decimal,
    pub drawdown_pct: Decimal,
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BotCommand {
    pub command_id: Uuid,
    pub action: BotCommandAction,
    pub bot_id: Uuid,
    pub user_id: Uuid,
    pub exchange_key_id: Option<Uuid>,
    pub name: Option<String>,
    pub exchange: Option<String>,
    pub symbol: Option<String>,
    pub strategy: Option<StrategyKind>,
    pub config: Option<Value>,
    pub risk_config: Option<Value>,
    pub pause_on_ws_disconnect: Option<bool>,
    pub requested_at: DateTime<Utc>,
    pub reason: Option<String>,
}
