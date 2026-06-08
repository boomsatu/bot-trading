use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use async_trait::async_trait;
use redis;
use shared::{AppError, AppResult, RedisKey, RedisStore};

use crate::{app::AppState, error::ApiError};

#[derive(Debug, Clone, Copy)]
pub struct RateLimitPolicy {
    pub bucket: &'static str,
    pub max_requests: u64,
    pub window: Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RateLimitOutcome {
    Allowed,
    Limited { retry_after_secs: u64 },
}

#[async_trait]
pub trait RateLimiter: Send + Sync {
    async fn check(&self, subject: &str, policy: RateLimitPolicy) -> AppResult<RateLimitOutcome>;
}

#[derive(Debug, Clone)]
pub struct RedisSlidingWindowRateLimiter {
    redis: RedisStore,
}

impl RedisSlidingWindowRateLimiter {
    pub fn new(redis: RedisStore) -> Self {
        Self { redis }
    }
}

#[async_trait]
impl RateLimiter for RedisSlidingWindowRateLimiter {
    async fn check(&self, subject: &str, policy: RateLimitPolicy) -> AppResult<RateLimitOutcome> {
        let key = RedisKey::rate_limit(subject, policy.bucket);
        let now_ms = chrono::Utc::now().timestamp_millis();
        let window_ms = i64::try_from(policy.window.as_millis())
            .map_err(|_| AppError::Config("rate limit window terlalu besar".to_string()))?;
        let start_ms = now_ms - window_ms;
        let member = format!("{now_ms}:{}", uuid::Uuid::new_v4());
        let ttl_secs = policy.window.as_secs().max(1);

        let mut connection = self
            .redis
            .pool()
            .get()
            .await
            .map_err(|error| AppError::Cache(error.to_string()))?;

        redis::cmd("ZREMRANGEBYSCORE")
            .arg(&key)
            .arg(0)
            .arg(start_ms)
            .query_async::<()>(&mut connection)
            .await
            .map_err(|error| AppError::Cache(error.to_string()))?;
        let current_count = redis::cmd("ZCARD")
            .arg(&key)
            .query_async::<u64>(&mut connection)
            .await
            .map_err(|error| AppError::Cache(error.to_string()))?;

        if current_count >= policy.max_requests {
            let oldest_entry = redis::cmd("ZRANGE")
                .arg(&key)
                .arg(0)
                .arg(0)
                .arg("WITHSCORES")
                .query_async::<Vec<String>>(&mut connection)
                .await
                .map_err(|error| AppError::Cache(error.to_string()))?;
            let retry_after_secs = oldest_entry
                .get(1)
                .and_then(|score| score.parse::<i64>().ok())
                .map(|oldest_ms| ((oldest_ms + window_ms - now_ms + 999) / 1000).max(1) as u64)
                .unwrap_or(1);
            redis::cmd("EXPIRE")
                .arg(&key)
                .arg(ttl_secs)
                .query_async::<()>(&mut connection)
                .await
                .map_err(|error| AppError::Cache(error.to_string()))?;

            return Ok(RateLimitOutcome::Limited { retry_after_secs });
        }

        redis::cmd("ZADD")
            .arg(&key)
            .arg(now_ms)
            .arg(member)
            .query_async::<()>(&mut connection)
            .await
            .map_err(|error| AppError::Cache(error.to_string()))?;
        redis::cmd("EXPIRE")
            .arg(&key)
            .arg(ttl_secs)
            .query_async::<()>(&mut connection)
            .await
            .map_err(|error| AppError::Cache(error.to_string()))?;

        Ok(RateLimitOutcome::Allowed)
    }
}

#[derive(Debug, Default)]
struct MemoryState {
    buckets: HashMap<String, VecDeque<Instant>>,
}

#[derive(Debug, Clone, Default)]
pub struct InMemoryRateLimiter {
    state: Arc<Mutex<MemoryState>>,
}

#[async_trait]
impl RateLimiter for InMemoryRateLimiter {
    async fn check(&self, subject: &str, policy: RateLimitPolicy) -> AppResult<RateLimitOutcome> {
        let now = Instant::now();
        let key = format!("{}:{subject}", policy.bucket);
        let mut state = self.state.lock().expect("lock should not be poisoned");
        let bucket = state.buckets.entry(key).or_default();

        while let Some(front) = bucket.front() {
            if now.duration_since(*front) >= policy.window {
                bucket.pop_front();
            } else {
                break;
            }
        }

        if bucket.len() as u64 >= policy.max_requests {
            let retry_after_secs = bucket
                .front()
                .map(|front| {
                    policy
                        .window
                        .saturating_sub(now.duration_since(*front))
                        .as_secs()
                        .max(1)
                })
                .unwrap_or(1);
            return Ok(RateLimitOutcome::Limited { retry_after_secs });
        }

        bucket.push_back(now);
        Ok(RateLimitOutcome::Allowed)
    }
}

#[derive(Debug, Clone)]
pub struct FallbackRateLimiter<P, F> {
    primary: P,
    fallback: F,
}

impl<P, F> FallbackRateLimiter<P, F> {
    pub fn new(primary: P, fallback: F) -> Self {
        Self { primary, fallback }
    }
}

#[async_trait]
impl<P, F> RateLimiter for FallbackRateLimiter<P, F>
where
    P: RateLimiter + Send + Sync,
    F: RateLimiter + Send + Sync,
{
    async fn check(&self, subject: &str, policy: RateLimitPolicy) -> AppResult<RateLimitOutcome> {
        match self.primary.check(subject, policy).await {
            Ok(result) => Ok(result),
            Err(_error) => self.fallback.check(subject, policy).await,
        }
    }
}

pub async fn enforce_auth_rate_limit(
    state: &AppState,
    subject: impl Into<String>,
) -> Result<(), ApiError> {
    enforce(state, subject.into(), state.auth_rate_limit_policy()).await
}

pub async fn enforce_api_rate_limit(
    state: &AppState,
    subject: impl Into<String>,
) -> Result<(), ApiError> {
    enforce(state, subject.into(), state.api_rate_limit_policy()).await
}

async fn enforce(
    state: &AppState,
    subject: String,
    policy: RateLimitPolicy,
) -> Result<(), ApiError> {
    match state.rate_limiter.check(subject.as_str(), policy).await? {
        RateLimitOutcome::Allowed => Ok(()),
        RateLimitOutcome::Limited { retry_after_secs } => Err(ApiError::rate_limited(
            "batas request tercapai, silakan coba lagi nanti",
            retry_after_secs,
        )),
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{InMemoryRateLimiter, RateLimitOutcome, RateLimitPolicy, RateLimiter};

    #[tokio::test]
    async fn in_memory_limiter_blocks_burst_requests() {
        let limiter = InMemoryRateLimiter::default();
        let policy = RateLimitPolicy {
            bucket: "auth",
            max_requests: 2,
            window: Duration::from_secs(1),
        };

        assert_eq!(
            limiter
                .check("alice@example.com", policy)
                .await
                .expect("first request should succeed"),
            RateLimitOutcome::Allowed
        );
        assert_eq!(
            limiter
                .check("alice@example.com", policy)
                .await
                .expect("second request should succeed"),
            RateLimitOutcome::Allowed
        );
        assert!(matches!(
            limiter
                .check("alice@example.com", policy)
                .await
                .expect("third request should return limited"),
            RateLimitOutcome::Limited { .. }
        ));
    }

    #[tokio::test]
    async fn in_memory_limiter_expires_window_and_isolates_subjects() {
        let limiter = InMemoryRateLimiter::default();
        let policy = RateLimitPolicy {
            bucket: "auth",
            max_requests: 1,
            window: Duration::from_millis(50),
        };

        assert_eq!(
            limiter
                .check("alice@example.com", policy)
                .await
                .expect("request should succeed"),
            RateLimitOutcome::Allowed
        );
        assert_eq!(
            limiter
                .check("bob@example.com", policy)
                .await
                .expect("other subject should be isolated"),
            RateLimitOutcome::Allowed
        );
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert_eq!(
            limiter
                .check("alice@example.com", policy)
                .await
                .expect("window should expire"),
            RateLimitOutcome::Allowed
        );
    }
}
