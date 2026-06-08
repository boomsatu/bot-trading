use std::{
    collections::HashMap,
    sync::{Arc, RwLock},
    time::Duration,
};

use async_trait::async_trait;
use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use shared::{
    AppResult, BotRecord, Database, ExchangeKeyRecord, NewBot, PnlSnapshotRecord, RedisKey,
    RedisStore, TradeRecord, UserRecord,
};
use sqlx::FromRow;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SessionRecord {
    pub user_id: Uuid,
    pub email: String,
    pub refresh_token_id: Uuid,
}

#[async_trait]
pub trait GatewayStore: Send + Sync {
    async fn find_user_by_email(&self, email: &str) -> AppResult<Option<UserRecord>>;
    async fn find_user_by_id(&self, user_id: Uuid) -> AppResult<Option<UserRecord>>;
    async fn find_exchange_key_by_id(
        &self,
        exchange_key_id: Uuid,
    ) -> AppResult<Option<ExchangeKeyRecord>>;
    async fn list_bots_by_user(&self, user_id: Uuid) -> AppResult<Vec<BotRecord>>;
    async fn find_bot_by_id(&self, bot_id: Uuid) -> AppResult<Option<BotRecord>>;
    async fn create_bot(&self, input: &NewBot) -> AppResult<BotRecord>;
    async fn update_bot(
        &self,
        bot_id: Uuid,
        name: String,
        config: Value,
        risk_config: Value,
    ) -> AppResult<BotRecord>;
    async fn update_bot_status(&self, bot_id: Uuid, status: &str) -> AppResult<BotRecord>;
    async fn delete_bot(&self, bot_id: Uuid) -> AppResult<bool>;
    async fn list_trades_by_bot(&self, bot_id: Uuid) -> AppResult<Vec<TradeRecord>>;
    async fn latest_pnl_by_bot(&self, bot_id: Uuid) -> AppResult<Option<PnlSnapshotRecord>>;
}

#[async_trait]
pub trait SessionStore: Send + Sync {
    async fn set_session(
        &self,
        session_id: &str,
        session: &SessionRecord,
        ttl: Duration,
    ) -> AppResult<()>;
    async fn get_session(&self, session_id: &str) -> AppResult<Option<SessionRecord>>;
    async fn delete_session(&self, session_id: &str) -> AppResult<bool>;
}

#[derive(Debug, Clone)]
pub struct DatabaseGatewayStore {
    database: Database,
}

impl DatabaseGatewayStore {
    pub fn new(database: Database) -> Self {
        Self { database }
    }
}

#[derive(Debug, Clone, FromRow)]
struct BotSqlRow {
    id: Uuid,
    user_id: Uuid,
    exchange_key_id: Uuid,
    name: String,
    exchange: String,
    symbol: String,
    strategy: String,
    config: Value,
    risk_config: Value,
    status: String,
    created_at: chrono::DateTime<chrono::Utc>,
    updated_at: chrono::DateTime<chrono::Utc>,
}

impl From<BotSqlRow> for BotRecord {
    fn from(value: BotSqlRow) -> Self {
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

#[async_trait]
impl GatewayStore for DatabaseGatewayStore {
    async fn find_user_by_email(&self, email: &str) -> AppResult<Option<UserRecord>> {
        self.database.users().find_by_email(email).await
    }

    async fn find_user_by_id(&self, user_id: Uuid) -> AppResult<Option<UserRecord>> {
        self.database.users().find_by_id(user_id).await
    }

    async fn find_exchange_key_by_id(
        &self,
        exchange_key_id: Uuid,
    ) -> AppResult<Option<ExchangeKeyRecord>> {
        self.database
            .exchange_keys()
            .find_by_id(exchange_key_id)
            .await
    }

    async fn list_bots_by_user(&self, user_id: Uuid) -> AppResult<Vec<BotRecord>> {
        self.database.bots().list_by_user(user_id).await
    }

    async fn find_bot_by_id(&self, bot_id: Uuid) -> AppResult<Option<BotRecord>> {
        self.database.bots().find_by_id(bot_id).await
    }

    async fn create_bot(&self, input: &NewBot) -> AppResult<BotRecord> {
        self.database.bots().create(input).await
    }

    async fn update_bot(
        &self,
        bot_id: Uuid,
        name: String,
        config: Value,
        risk_config: Value,
    ) -> AppResult<BotRecord> {
        let row = sqlx::query_as::<_, BotSqlRow>(
            "UPDATE bots
             SET name = $2, config = $3, risk_config = $4, updated_at = NOW()
             WHERE id = $1
             RETURNING
                id, user_id, exchange_key_id, name, exchange, symbol, strategy,
                config, risk_config, status, created_at, updated_at",
        )
        .bind(bot_id)
        .bind(name)
        .bind(config)
        .bind(risk_config)
        .fetch_one(self.database.pool())
        .await?;

        Ok(row.into())
    }

    async fn update_bot_status(&self, bot_id: Uuid, status: &str) -> AppResult<BotRecord> {
        self.database.bots().update_status(bot_id, status).await
    }

    async fn delete_bot(&self, bot_id: Uuid) -> AppResult<bool> {
        self.database.bots().delete(bot_id).await
    }

    async fn list_trades_by_bot(&self, bot_id: Uuid) -> AppResult<Vec<TradeRecord>> {
        self.database.trades().list_by_bot(bot_id).await
    }

    async fn latest_pnl_by_bot(&self, bot_id: Uuid) -> AppResult<Option<PnlSnapshotRecord>> {
        self.database.pnl_snapshots().latest_by_bot(bot_id).await
    }
}

#[derive(Debug, Clone)]
pub struct RedisSessionStore {
    redis: RedisStore,
}

impl RedisSessionStore {
    pub fn new(redis: RedisStore) -> Self {
        Self { redis }
    }
}

#[async_trait]
impl SessionStore for RedisSessionStore {
    async fn set_session(
        &self,
        session_id: &str,
        session: &SessionRecord,
        ttl: Duration,
    ) -> AppResult<()> {
        self.redis
            .set_json(&RedisKey::session(session_id), session, Some(ttl))
            .await
    }

    async fn get_session(&self, session_id: &str) -> AppResult<Option<SessionRecord>> {
        self.redis.get_json(&RedisKey::session(session_id)).await
    }

    async fn delete_session(&self, session_id: &str) -> AppResult<bool> {
        self.redis.delete(&RedisKey::session(session_id)).await
    }
}

#[derive(Debug, Default)]
struct InMemoryState {
    users: HashMap<Uuid, UserRecord>,
    users_by_email: HashMap<String, Uuid>,
    exchange_keys: HashMap<Uuid, ExchangeKeyRecord>,
    bots: HashMap<Uuid, BotRecord>,
    trades: HashMap<Uuid, Vec<TradeRecord>>,
    pnl: HashMap<Uuid, PnlSnapshotRecord>,
}

#[derive(Debug, Clone, Default)]
pub struct InMemoryGatewayStore {
    state: Arc<RwLock<InMemoryState>>,
}

impl InMemoryGatewayStore {
    pub fn with_user(self, user: UserRecord) -> Self {
        {
            let mut state = self.state.write().expect("lock should not be poisoned");
            state.users_by_email.insert(user.email.clone(), user.id);
            state.users.insert(user.id, user);
        }
        self
    }

    pub fn with_exchange_key(self, exchange_key: ExchangeKeyRecord) -> Self {
        self.state
            .write()
            .expect("lock should not be poisoned")
            .exchange_keys
            .insert(exchange_key.id, exchange_key);
        self
    }

    pub fn with_bot(self, bot: BotRecord) -> Self {
        self.state
            .write()
            .expect("lock should not be poisoned")
            .bots
            .insert(bot.id, bot);
        self
    }

    pub fn with_trades(self, bot_id: Uuid, trades: Vec<TradeRecord>) -> Self {
        self.state
            .write()
            .expect("lock should not be poisoned")
            .trades
            .insert(bot_id, trades);
        self
    }

    pub fn with_pnl(self, pnl: PnlSnapshotRecord) -> Self {
        self.state
            .write()
            .expect("lock should not be poisoned")
            .pnl
            .insert(pnl.bot_id, pnl);
        self
    }
}

#[async_trait]
impl GatewayStore for InMemoryGatewayStore {
    async fn find_user_by_email(&self, email: &str) -> AppResult<Option<UserRecord>> {
        let state = self.state.read().expect("lock should not be poisoned");
        Ok(state
            .users_by_email
            .get(email)
            .and_then(|id| state.users.get(id))
            .cloned())
    }

    async fn find_user_by_id(&self, user_id: Uuid) -> AppResult<Option<UserRecord>> {
        Ok(self
            .state
            .read()
            .expect("lock should not be poisoned")
            .users
            .get(&user_id)
            .cloned())
    }

    async fn find_exchange_key_by_id(
        &self,
        exchange_key_id: Uuid,
    ) -> AppResult<Option<ExchangeKeyRecord>> {
        Ok(self
            .state
            .read()
            .expect("lock should not be poisoned")
            .exchange_keys
            .get(&exchange_key_id)
            .cloned())
    }

    async fn list_bots_by_user(&self, user_id: Uuid) -> AppResult<Vec<BotRecord>> {
        let mut bots = self
            .state
            .read()
            .expect("lock should not be poisoned")
            .bots
            .values()
            .filter(|bot| bot.user_id == user_id)
            .cloned()
            .collect::<Vec<_>>();
        bots.sort_by_key(|bot| bot.created_at);
        Ok(bots)
    }

    async fn find_bot_by_id(&self, bot_id: Uuid) -> AppResult<Option<BotRecord>> {
        Ok(self
            .state
            .read()
            .expect("lock should not be poisoned")
            .bots
            .get(&bot_id)
            .cloned())
    }

    async fn create_bot(&self, input: &NewBot) -> AppResult<BotRecord> {
        let now = Utc::now();
        let bot = BotRecord {
            id: Uuid::new_v4(),
            user_id: input.user_id,
            exchange_key_id: input.exchange_key_id,
            name: input.name.clone(),
            exchange: input.exchange.clone(),
            symbol: input.symbol.clone(),
            strategy: input.strategy.clone(),
            config: input.config.clone(),
            risk_config: input.risk_config.clone(),
            status: input.status.clone(),
            created_at: now,
            updated_at: now,
        };
        self.state
            .write()
            .expect("lock should not be poisoned")
            .bots
            .insert(bot.id, bot.clone());
        Ok(bot)
    }

    async fn update_bot(
        &self,
        bot_id: Uuid,
        name: String,
        config: Value,
        risk_config: Value,
    ) -> AppResult<BotRecord> {
        let mut state = self.state.write().expect("lock should not be poisoned");
        let bot = state
            .bots
            .get_mut(&bot_id)
            .expect("bot should exist for tests");
        bot.name = name;
        bot.config = config;
        bot.risk_config = risk_config;
        bot.updated_at = Utc::now();
        Ok(bot.clone())
    }

    async fn update_bot_status(&self, bot_id: Uuid, status: &str) -> AppResult<BotRecord> {
        let mut state = self.state.write().expect("lock should not be poisoned");
        let bot = state
            .bots
            .get_mut(&bot_id)
            .expect("bot should exist for tests");
        bot.status = status.to_string();
        bot.updated_at = Utc::now();
        Ok(bot.clone())
    }

    async fn delete_bot(&self, bot_id: Uuid) -> AppResult<bool> {
        Ok(self
            .state
            .write()
            .expect("lock should not be poisoned")
            .bots
            .remove(&bot_id)
            .is_some())
    }

    async fn list_trades_by_bot(&self, bot_id: Uuid) -> AppResult<Vec<TradeRecord>> {
        Ok(self
            .state
            .read()
            .expect("lock should not be poisoned")
            .trades
            .get(&bot_id)
            .cloned()
            .unwrap_or_default())
    }

    async fn latest_pnl_by_bot(&self, bot_id: Uuid) -> AppResult<Option<PnlSnapshotRecord>> {
        Ok(self
            .state
            .read()
            .expect("lock should not be poisoned")
            .pnl
            .get(&bot_id)
            .cloned())
    }
}

#[derive(Debug, Clone, Default)]
pub struct InMemorySessionStore {
    state: Arc<RwLock<HashMap<String, SessionRecord>>>,
}

#[async_trait]
impl SessionStore for InMemorySessionStore {
    async fn set_session(
        &self,
        session_id: &str,
        session: &SessionRecord,
        _ttl: Duration,
    ) -> AppResult<()> {
        self.state
            .write()
            .expect("lock should not be poisoned")
            .insert(session_id.to_string(), session.clone());
        Ok(())
    }

    async fn get_session(&self, session_id: &str) -> AppResult<Option<SessionRecord>> {
        Ok(self
            .state
            .read()
            .expect("lock should not be poisoned")
            .get(session_id)
            .cloned())
    }

    async fn delete_session(&self, session_id: &str) -> AppResult<bool> {
        Ok(self
            .state
            .write()
            .expect("lock should not be poisoned")
            .remove(session_id)
            .is_some())
    }
}
