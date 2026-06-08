use std::time::Duration;

use deadpool_redis::{
    Config, Connection, Pool, Runtime,
    redis::{self, AsyncCommands},
};
use serde::{Serialize, de::DeserializeOwned};
use uuid::Uuid;

use crate::error::{AppError, AppResult};

#[derive(Debug, Clone)]
pub struct RedisStore {
    pool: Pool,
}

impl RedisStore {
    pub fn new(redis_url: impl Into<String>, max_pool_size: usize) -> AppResult<Self> {
        let mut config = Config::from_url(redis_url.into());
        let mut pool_config = config.get_pool_config();
        pool_config.max_size = max_pool_size;
        config.pool = Some(pool_config);

        let pool = config
            .create_pool(Some(Runtime::Tokio1))
            .map_err(|error| AppError::Cache(error.to_string()))?;

        Ok(Self { pool })
    }

    pub fn pool(&self) -> &Pool {
        &self.pool
    }

    pub async fn ping(&self) -> AppResult<()> {
        let mut connection = self.connection().await?;
        let pong: String = redis::cmd("PING")
            .query_async(&mut connection)
            .await
            .map_err(|error| AppError::Cache(error.to_string()))?;

        if pong == "PONG" {
            Ok(())
        } else {
            Err(AppError::Cache(format!(
                "unexpected Redis PING response: {pong}"
            )))
        }
    }

    pub async fn set_json<T>(&self, key: &str, value: &T, ttl: Option<Duration>) -> AppResult<()>
    where
        T: Serialize,
    {
        let mut connection = self.connection().await?;
        let payload = serde_json::to_string(value)?;

        match ttl {
            Some(ttl) => {
                let ttl_seconds = ttl.as_secs().max(1);
                connection
                    .set_ex::<_, _, ()>(key, payload, ttl_seconds)
                    .await
                    .map_err(|error| AppError::Cache(error.to_string()))?;
            }
            None => {
                connection
                    .set::<_, _, ()>(key, payload)
                    .await
                    .map_err(|error| AppError::Cache(error.to_string()))?;
            }
        }

        Ok(())
    }

    pub async fn get_json<T>(&self, key: &str) -> AppResult<Option<T>>
    where
        T: DeserializeOwned,
    {
        let mut connection = self.connection().await?;
        let payload = connection
            .get::<_, Option<String>>(key)
            .await
            .map_err(|error| AppError::Cache(error.to_string()))?;

        payload
            .map(|value| serde_json::from_str(&value))
            .transpose()
            .map_err(AppError::from)
    }

    pub async fn delete(&self, key: &str) -> AppResult<bool> {
        let mut connection = self.connection().await?;
        let deleted = connection
            .del::<_, i64>(key)
            .await
            .map_err(|error| AppError::Cache(error.to_string()))?;
        Ok(deleted > 0)
    }

    pub async fn ttl_seconds(&self, key: &str) -> AppResult<Option<i64>> {
        let mut connection = self.connection().await?;
        let ttl = connection
            .ttl::<_, i64>(key)
            .await
            .map_err(|error| AppError::Cache(error.to_string()))?;

        Ok((ttl >= 0).then_some(ttl))
    }

    async fn connection(&self) -> AppResult<Connection> {
        self.pool
            .get()
            .await
            .map_err(|error| AppError::Cache(error.to_string()))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RedisKey;

impl RedisKey {
    pub fn session(session_id: impl AsRef<str>) -> String {
        format!("session:{}", session_id.as_ref())
    }

    pub fn price(exchange: impl AsRef<str>, symbol: impl AsRef<str>) -> String {
        format!("price:{}:{}", exchange.as_ref(), symbol.as_ref())
    }

    pub fn bot_state(bot_id: Uuid) -> String {
        format!("bot_state:{bot_id}")
    }

    pub fn rate_limit(subject: impl AsRef<str>, bucket: impl AsRef<str>) -> String {
        format!("rate_limit:{}:{}", subject.as_ref(), bucket.as_ref())
    }

    pub fn risk(bot_id: Uuid, rule: impl AsRef<str>) -> String {
        format!("risk:{bot_id}:{}", rule.as_ref())
    }
}

#[cfg(test)]
mod tests {
    use std::{path::PathBuf, process::Command, time::Duration};

    use mini_redis::server;
    use serde::{Deserialize, Serialize};
    use tokio::{net::TcpListener, sync::oneshot};
    use uuid::Uuid;

    use super::{RedisKey, RedisStore};

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    struct SessionRecord {
        user_id: Uuid,
        token: String,
    }

    #[tokio::test]
    async fn key_schema_uses_expected_namespaces() {
        let bot_id = Uuid::nil();
        assert_eq!(RedisKey::session("abc"), "session:abc");
        assert_eq!(
            RedisKey::price("binance", "BTCUSDT"),
            "price:binance:BTCUSDT"
        );
        assert_eq!(RedisKey::bot_state(bot_id), format!("bot_state:{bot_id}"));
        assert_eq!(
            RedisKey::rate_limit("user-1", "auth"),
            "rate_limit:user-1:auth"
        );
        assert_eq!(
            RedisKey::risk(bot_id, "drawdown"),
            format!("risk:{bot_id}:drawdown")
        );
    }

    #[tokio::test]
    async fn set_and_get_work_with_mini_redis() {
        let (redis_url, shutdown_tx, server_handle) = spawn_redis_server().await;
        let store = RedisStore::new(redis_url, 4).expect("pool should initialize");

        let key = RedisKey::session("integration-session");
        let session = SessionRecord {
            user_id: Uuid::new_v4(),
            token: "jwt-token".to_string(),
        };

        store
            .set_json(&key, &session, None)
            .await
            .expect("set should work");

        let loaded = store
            .get_json::<SessionRecord>(&key)
            .await
            .expect("get should work");
        assert_eq!(loaded, Some(session.clone()));

        let _ = shutdown_tx.send(());
        server_handle
            .await
            .expect("server should shut down cleanly");
    }

    #[tokio::test]
    #[ignore = "requires real Redis server"]
    async fn ping_set_get_delete_and_ttl_work_with_real_redis() {
        let store = RedisStore::new("redis://127.0.0.1:6379", 4).expect("pool should initialize");
        store.ping().await.expect("redis should respond to ping");

        let key = RedisKey::session("docker-session");
        let session = SessionRecord {
            user_id: Uuid::new_v4(),
            token: "jwt-token".to_string(),
        };

        let _ = store.delete(&key).await;

        store
            .set_json(&key, &session, Some(Duration::from_secs(30)))
            .await
            .expect("set should work");

        let loaded = store
            .get_json::<SessionRecord>(&key)
            .await
            .expect("get should work");
        assert_eq!(loaded, Some(session.clone()));

        let ttl = store
            .ttl_seconds(&key)
            .await
            .expect("ttl should work")
            .expect("ttl should exist");
        assert!((1..=30).contains(&ttl));

        let deleted = store.delete(&key).await.expect("delete should work");
        assert!(deleted);

        let missing = store
            .get_json::<SessionRecord>(&key)
            .await
            .expect("get after delete should work");
        assert_eq!(missing, None);
    }

    #[tokio::test]
    #[ignore = "requires docker compose redis service"]
    async fn reconnects_after_real_redis_restart() {
        let store = RedisStore::new("redis://127.0.0.1:6379", 4).expect("pool should initialize");
        let key = RedisKey::session("redis-reconnect");
        let session = SessionRecord {
            user_id: Uuid::new_v4(),
            token: "reconnect-token".to_string(),
        };

        store
            .set_json(&key, &session, None)
            .await
            .expect("initial set should work");

        restart_redis_container();

        let mut last_error = None;
        for _attempt in 0..20 {
            match store.ping().await {
                Ok(()) => {
                    store
                        .set_json(&key, &session, None)
                        .await
                        .expect("set after reconnect should work");
                    let loaded = store
                        .get_json::<SessionRecord>(&key)
                        .await
                        .expect("get after reconnect should work");
                    assert_eq!(loaded, Some(session.clone()));
                    let _ = store.delete(&key).await;
                    return;
                }
                Err(error) => {
                    last_error = Some(error.to_string());
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        }

        panic!(
            "redis did not recover after restart: {}",
            last_error.unwrap_or_else(|| "unknown error".to_string())
        );
    }

    async fn spawn_redis_server() -> (String, oneshot::Sender<()>, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("listener should bind");
        let address = listener
            .local_addr()
            .expect("listener should expose address");
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

        let handle = tokio::spawn(async move {
            server::run(listener, async {
                let _ = shutdown_rx.await;
            })
            .await
            .expect("mini redis server should run");
        });

        (format!("redis://{address}"), shutdown_tx, handle)
    }

    fn restart_redis_container() {
        let workspace_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .expect("shared crate should live in workspace")
            .to_path_buf();

        let status = Command::new("docker")
            .args(["compose", "restart", "redis"])
            .current_dir(workspace_root)
            .status()
            .expect("docker compose restart redis should execute");

        assert!(
            status.success(),
            "docker compose restart redis should succeed"
        );
    }
}
