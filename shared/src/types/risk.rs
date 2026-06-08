use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RiskConfig {
    pub max_drawdown_pct: Decimal,
    pub daily_loss_limit: Decimal,
    pub max_position_size: Decimal,
    pub max_order_frequency: u32,
    pub max_leverage: u32,
    pub blacklist_symbols: Vec<String>,
    pub allowed_hours_utc: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RiskAction {
    Reject,
    PauseBot,
    StopBot,
    StopAllBots,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RiskAlert {
    pub id: Uuid,
    pub bot_id: Uuid,
    pub user_id: Uuid,
    pub rule: String,
    pub value: Decimal,
    pub threshold: Decimal,
    pub action: RiskAction,
    pub detail: Option<serde_json::Value>,
    pub occurred_at: DateTime<Utc>,
}
