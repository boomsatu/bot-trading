use axum::{
    Json,
    extract::{Path, State},
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use shared::{
    AppError, BotRecord, NewBot,
    types::bot::{BotCommand, BotCommandAction, StrategyKind},
};
use uuid::Uuid;

use crate::{
    app::AppState,
    auth::AuthenticatedUser,
    error::{ApiError, ApiResult},
    rate_limit::enforce_api_rate_limit,
    response::ApiResponse,
};

#[derive(Debug, Deserialize)]
pub struct CreateBotRequest {
    pub exchange_key_id: Uuid,
    pub name: String,
    pub exchange: String,
    pub symbol: String,
    pub strategy: StrategyKind,
    pub config: Value,
    pub risk_config: Value,
}

#[derive(Debug, Deserialize)]
pub struct UpdateBotRequest {
    pub name: Option<String>,
    pub config: Option<Value>,
    pub risk_config: Option<Value>,
}

#[derive(Debug, Serialize)]
pub struct BotResponse {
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
    pub created_at: chrono::DateTime<chrono::Utc>,
    pub updated_at: chrono::DateTime<chrono::Utc>,
}

#[derive(Debug, Serialize)]
pub struct BotDetailResponse {
    pub bot: BotResponse,
    pub pnl: Option<PnlSnapshotResponse>,
}

#[derive(Debug, Serialize)]
pub struct TradeResponse {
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
    pub executed_at: chrono::DateTime<chrono::Utc>,
}

#[derive(Debug, Serialize)]
pub struct PnlSnapshotResponse {
    pub bot_id: Uuid,
    pub user_id: Uuid,
    pub equity: Decimal,
    pub unrealized_pnl: Decimal,
    pub realized_pnl: Decimal,
    pub drawdown_pct: Decimal,
    pub snapshot_at: chrono::DateTime<chrono::Utc>,
}

#[derive(Debug, Serialize)]
pub struct BotPnlResponse {
    pub bot_id: Uuid,
    pub latest_snapshot: Option<PnlSnapshotResponse>,
}

pub async fn list_bots_handler(
    State(state): State<AppState>,
    authenticated_user: AuthenticatedUser,
) -> ApiResult<Json<ApiResponse<Vec<BotResponse>>>> {
    enforce_api_rate_limit(&state, format!("user:{}", authenticated_user.user_id)).await?;
    let bots = state
        .store
        .list_bots_by_user(authenticated_user.user_id)
        .await?;
    Ok(Json(ApiResponse::success(
        bots.into_iter().map(Into::into).collect(),
    )))
}

pub async fn create_bot_handler(
    State(state): State<AppState>,
    authenticated_user: AuthenticatedUser,
    Json(payload): Json<CreateBotRequest>,
) -> ApiResult<Json<ApiResponse<BotResponse>>> {
    enforce_api_rate_limit(&state, format!("user:{}", authenticated_user.user_id)).await?;
    validate_bot_payload(&payload, &state)?;
    let exchange_key = state
        .store
        .find_exchange_key_by_id(payload.exchange_key_id)
        .await?
        .ok_or_else(|| AppError::NotFound("exchange key tidak ditemukan".to_string()))?;

    if exchange_key.user_id != authenticated_user.user_id {
        return Err(ApiError::from(AppError::Authorization(
            "exchange key bukan milik user aktif".to_string(),
        )));
    }

    if !exchange_key
        .exchange
        .eq_ignore_ascii_case(payload.exchange.as_str())
    {
        return Err(ApiError::from(AppError::InvalidInput(
            "exchange pada bot harus sesuai dengan exchange key".to_string(),
        )));
    }

    let bot = state
        .store
        .create_bot(&NewBot {
            user_id: authenticated_user.user_id,
            exchange_key_id: payload.exchange_key_id,
            name: payload.name.trim().to_string(),
            exchange: payload.exchange.to_ascii_lowercase(),
            symbol: payload.symbol.to_ascii_uppercase(),
            strategy: strategy_as_str(payload.strategy).to_string(),
            config: payload.config,
            risk_config: payload.risk_config,
            status: "stopped".to_string(),
        })
        .await?;
    publish_bot_command(&state, &bot, BotCommandAction::Create, None).await?;

    Ok(Json(ApiResponse::success(bot.into())))
}

pub async fn get_bot_handler(
    State(state): State<AppState>,
    authenticated_user: AuthenticatedUser,
    Path(bot_id): Path<Uuid>,
) -> ApiResult<Json<ApiResponse<BotDetailResponse>>> {
    enforce_api_rate_limit(&state, format!("user:{}", authenticated_user.user_id)).await?;
    let bot = get_owned_bot(&state, authenticated_user.user_id, bot_id).await?;
    let pnl = state.store.latest_pnl_by_bot(bot.id).await?;

    Ok(Json(ApiResponse::success(BotDetailResponse {
        bot: bot.into(),
        pnl: pnl.map(Into::into),
    })))
}

pub async fn update_bot_handler(
    State(state): State<AppState>,
    authenticated_user: AuthenticatedUser,
    Path(bot_id): Path<Uuid>,
    Json(payload): Json<UpdateBotRequest>,
) -> ApiResult<Json<ApiResponse<BotResponse>>> {
    enforce_api_rate_limit(&state, format!("user:{}", authenticated_user.user_id)).await?;
    let existing_bot = get_owned_bot(&state, authenticated_user.user_id, bot_id).await?;
    ensure_bot_stopped(&existing_bot.status)?;

    let updated_bot = state
        .store
        .update_bot(
            existing_bot.id,
            payload.name.unwrap_or(existing_bot.name).trim().to_string(),
            payload.config.unwrap_or(existing_bot.config),
            payload.risk_config.unwrap_or(existing_bot.risk_config),
        )
        .await?;
    publish_bot_command(
        &state,
        &updated_bot,
        BotCommandAction::Update,
        Some("bot configuration updated from api-gateway".to_string()),
    )
    .await?;

    Ok(Json(ApiResponse::success(updated_bot.into())))
}

pub async fn delete_bot_handler(
    State(state): State<AppState>,
    authenticated_user: AuthenticatedUser,
    Path(bot_id): Path<Uuid>,
) -> ApiResult<Json<ApiResponse<Value>>> {
    enforce_api_rate_limit(&state, format!("user:{}", authenticated_user.user_id)).await?;
    let bot = get_owned_bot(&state, authenticated_user.user_id, bot_id).await?;
    ensure_bot_stopped(&bot.status)?;

    let deleted = state.store.delete_bot(bot.id).await?;
    publish_bot_command(
        &state,
        &bot,
        BotCommandAction::Delete,
        Some("bot deleted from api-gateway".to_string()),
    )
    .await?;
    Ok(Json(ApiResponse::success(serde_json::json!({
        "deleted": deleted
    }))))
}

pub async fn start_bot_handler(
    State(state): State<AppState>,
    authenticated_user: AuthenticatedUser,
    Path(bot_id): Path<Uuid>,
) -> ApiResult<Json<ApiResponse<BotResponse>>> {
    enforce_api_rate_limit(&state, format!("user:{}", authenticated_user.user_id)).await?;
    let bot = get_owned_bot(&state, authenticated_user.user_id, bot_id).await?;
    let updated = state.store.update_bot_status(bot.id, "running").await?;
    publish_bot_command(
        &state,
        &updated,
        BotCommandAction::Start,
        Some("bot start requested from api-gateway".to_string()),
    )
    .await?;
    Ok(Json(ApiResponse::success(updated.into())))
}

pub async fn stop_bot_handler(
    State(state): State<AppState>,
    authenticated_user: AuthenticatedUser,
    Path(bot_id): Path<Uuid>,
) -> ApiResult<Json<ApiResponse<BotResponse>>> {
    enforce_api_rate_limit(&state, format!("user:{}", authenticated_user.user_id)).await?;
    let bot = get_owned_bot(&state, authenticated_user.user_id, bot_id).await?;
    let updated = state.store.update_bot_status(bot.id, "stopped").await?;
    publish_bot_command(
        &state,
        &updated,
        BotCommandAction::Stop,
        Some("bot stop requested from api-gateway".to_string()),
    )
    .await?;
    Ok(Json(ApiResponse::success(updated.into())))
}

pub async fn list_bot_trades_handler(
    State(state): State<AppState>,
    authenticated_user: AuthenticatedUser,
    Path(bot_id): Path<Uuid>,
) -> ApiResult<Json<ApiResponse<Vec<TradeResponse>>>> {
    enforce_api_rate_limit(&state, format!("user:{}", authenticated_user.user_id)).await?;
    let bot = get_owned_bot(&state, authenticated_user.user_id, bot_id).await?;
    let trades = state.store.list_trades_by_bot(bot.id).await?;
    Ok(Json(ApiResponse::success(
        trades.into_iter().map(Into::into).collect(),
    )))
}

pub async fn get_bot_pnl_handler(
    State(state): State<AppState>,
    authenticated_user: AuthenticatedUser,
    Path(bot_id): Path<Uuid>,
) -> ApiResult<Json<ApiResponse<BotPnlResponse>>> {
    enforce_api_rate_limit(&state, format!("user:{}", authenticated_user.user_id)).await?;
    let bot = get_owned_bot(&state, authenticated_user.user_id, bot_id).await?;
    let pnl = state.store.latest_pnl_by_bot(bot.id).await?;
    Ok(Json(ApiResponse::success(BotPnlResponse {
        bot_id: bot.id,
        latest_snapshot: pnl.map(Into::into),
    })))
}

pub async fn market_symbols_handler(
    State(state): State<AppState>,
) -> ApiResult<Json<ApiResponse<Vec<String>>>> {
    Ok(Json(ApiResponse::success(state.supported_symbols.clone())))
}

fn validate_bot_payload(payload: &CreateBotRequest, state: &AppState) -> ApiResult<()> {
    if payload.name.trim().is_empty() {
        return Err(ApiError::from(AppError::InvalidInput(
            "nama bot wajib diisi".to_string(),
        )));
    }
    if payload.symbol.trim().is_empty() || payload.exchange.trim().is_empty() {
        return Err(ApiError::from(AppError::InvalidInput(
            "exchange dan symbol wajib diisi".to_string(),
        )));
    }
    if !state
        .supported_symbols
        .iter()
        .any(|symbol| symbol.eq_ignore_ascii_case(payload.symbol.as_str()))
    {
        return Err(ApiError::from(AppError::InvalidInput(format!(
            "symbol {} belum didukung gateway",
            payload.symbol
        ))));
    }
    Ok(())
}

async fn get_owned_bot(
    state: &AppState,
    user_id: Uuid,
    bot_id: Uuid,
) -> ApiResult<shared::BotRecord> {
    let bot = state
        .store
        .find_bot_by_id(bot_id)
        .await?
        .ok_or_else(|| AppError::NotFound("bot tidak ditemukan".to_string()))?;

    if bot.user_id != user_id {
        return Err(ApiError::from(AppError::Authorization(
            "bot bukan milik user aktif".to_string(),
        )));
    }

    Ok(bot)
}

fn ensure_bot_stopped(status: &str) -> ApiResult<()> {
    if status.eq_ignore_ascii_case("stopped") {
        return Ok(());
    }

    Err(ApiError::from(AppError::InvalidInput(
        "operasi ini hanya diizinkan saat bot berstatus stopped".to_string(),
    )))
}

async fn publish_bot_command(
    state: &AppState,
    bot: &BotRecord,
    action: BotCommandAction,
    reason: Option<String>,
) -> ApiResult<()> {
    state
        .bot_command_publisher
        .publish(&bot_command_from_record(bot, action, reason)?)
        .await?;
    Ok(())
}

fn bot_command_from_record(
    bot: &BotRecord,
    action: BotCommandAction,
    reason: Option<String>,
) -> ApiResult<BotCommand> {
    Ok(BotCommand {
        command_id: Uuid::new_v4(),
        action,
        bot_id: bot.id,
        user_id: bot.user_id,
        exchange_key_id: Some(bot.exchange_key_id),
        name: Some(bot.name.clone()),
        exchange: Some(bot.exchange.clone()),
        symbol: Some(bot.symbol.clone()),
        strategy: Some(parse_strategy_kind(bot.strategy.as_str())?),
        config: Some(bot.config.clone()),
        risk_config: Some(bot.risk_config.clone()),
        pause_on_ws_disconnect: None,
        requested_at: chrono::Utc::now(),
        reason,
    })
}

fn parse_strategy_kind(strategy: &str) -> ApiResult<StrategyKind> {
    match strategy {
        "grid" => Ok(StrategyKind::Grid),
        "dca" => Ok(StrategyKind::Dca),
        "scalping" => Ok(StrategyKind::Scalping),
        "arbitrage" => Ok(StrategyKind::Arbitrage),
        other => Err(ApiError::from(AppError::InvalidInput(format!(
            "strategy bot tidak dikenali: {other}"
        )))),
    }
}

fn strategy_as_str(strategy: StrategyKind) -> &'static str {
    match strategy {
        StrategyKind::Grid => "grid",
        StrategyKind::Dca => "dca",
        StrategyKind::Scalping => "scalping",
        StrategyKind::Arbitrage => "arbitrage",
    }
}

impl From<shared::BotRecord> for BotResponse {
    fn from(value: shared::BotRecord) -> Self {
        Self {
            id: value.id,
            user_id: value.user_id,
            exchange_key_id: value.exchange_key_id,
            name: value.name,
            exchange: value.exchange,
            symbol: value.symbol,
            strategy: value.strategy,
            config: value.config,
            risk_config: value.risk_config,
            status: value.status,
            created_at: value.created_at,
            updated_at: value.updated_at,
        }
    }
}

impl From<shared::TradeRecord> for TradeResponse {
    fn from(value: shared::TradeRecord) -> Self {
        Self {
            id: value.id,
            bot_id: value.bot_id,
            user_id: value.user_id,
            exchange: value.exchange,
            symbol: value.symbol,
            order_id: value.order_id,
            side: value.side,
            qty: value.qty,
            price: value.price,
            fee: value.fee,
            fee_asset: value.fee_asset,
            realized_pnl: value.realized_pnl,
            strategy: value.strategy,
            executed_at: value.executed_at,
        }
    }
}

impl From<shared::PnlSnapshotRecord> for PnlSnapshotResponse {
    fn from(value: shared::PnlSnapshotRecord) -> Self {
        Self {
            bot_id: value.bot_id,
            user_id: value.user_id,
            equity: value.equity,
            unrealized_pnl: value.unrealized_pnl,
            realized_pnl: value.realized_pnl,
            drawdown_pct: value.drawdown_pct,
            snapshot_at: value.snapshot_at,
        }
    }
}
