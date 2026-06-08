use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::Result;
use axum::{
    Json, Router,
    extract::State,
    http::{Method, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use broker::{Broker, BrokerConfig};
use serde::Serialize;
use tower_http::{
    compression::CompressionLayer,
    cors::{Any, CorsLayer},
    trace::TraceLayer,
};

use crate::{
    auth::{self, AuthConfig},
    bots,
    config::ApiGatewayConfig,
    publisher::{BotCommandPublisher, BrokerBotCommandPublisher},
    rate_limit::{
        FallbackRateLimiter, InMemoryRateLimiter, RateLimitPolicy, RateLimiter,
        RedisSlidingWindowRateLimiter,
    },
    response::{ApiResponse, ErrorResponse},
    store::{DatabaseGatewayStore, GatewayStore, RedisSessionStore, SessionStore},
};

const SERVICE_NAME: &str = "api-gateway";
const SERVICE_VERSION: &str = env!("CARGO_PKG_VERSION");

#[derive(Debug)]
struct AppStateInner {
    started_at: Instant,
}

#[derive(Clone)]
pub struct AppState {
    inner: Arc<AppStateInner>,
    pub store: Arc<dyn GatewayStore>,
    pub sessions: Arc<dyn SessionStore>,
    pub bot_command_publisher: Arc<dyn BotCommandPublisher>,
    pub rate_limiter: Arc<dyn RateLimiter>,
    pub auth: AuthConfig,
    pub supported_symbols: Vec<String>,
    pub rate_limit_window: Duration,
    pub auth_rate_limit_per_window: u64,
    pub api_rate_limit_per_window: u64,
}

#[derive(Debug, Clone)]
pub struct AppRuntimeConfig {
    pub auth: AuthConfig,
    pub supported_symbols: Vec<String>,
    pub rate_limit_window: Duration,
    pub auth_rate_limit_per_window: u64,
    pub api_rate_limit_per_window: u64,
}

impl std::fmt::Debug for AppState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AppState")
            .field("supported_symbols", &self.supported_symbols)
            .finish_non_exhaustive()
    }
}

impl AppState {
    pub fn new(
        store: Arc<dyn GatewayStore>,
        sessions: Arc<dyn SessionStore>,
        bot_command_publisher: Arc<dyn BotCommandPublisher>,
        rate_limiter: Arc<dyn RateLimiter>,
        runtime: AppRuntimeConfig,
    ) -> Self {
        Self {
            inner: Arc::new(AppStateInner {
                started_at: Instant::now(),
            }),
            store,
            sessions,
            bot_command_publisher,
            rate_limiter,
            auth: runtime.auth,
            supported_symbols: runtime.supported_symbols,
            rate_limit_window: runtime.rate_limit_window,
            auth_rate_limit_per_window: runtime.auth_rate_limit_per_window,
            api_rate_limit_per_window: runtime.api_rate_limit_per_window,
        }
    }

    fn uptime_secs(&self) -> u64 {
        self.inner.started_at.elapsed().as_secs()
    }

    pub fn auth_rate_limit_policy(&self) -> RateLimitPolicy {
        RateLimitPolicy {
            bucket: "auth",
            max_requests: self.auth_rate_limit_per_window,
            window: self.rate_limit_window,
        }
    }

    pub fn api_rate_limit_policy(&self) -> RateLimitPolicy {
        RateLimitPolicy {
            bucket: "api",
            max_requests: self.api_rate_limit_per_window,
            window: self.rate_limit_window,
        }
    }
}

#[derive(Debug, Serialize)]
struct HealthPayload {
    service: &'static str,
    status: &'static str,
    version: &'static str,
    uptime_secs: u64,
}

pub async fn build_router(config: &ApiGatewayConfig) -> Result<Router> {
    let database = shared::Database::connect(&config.database_url).await?;
    let redis = shared::RedisStore::new(&config.redis_url, 16)?;
    let broker = Arc::new(Broker::new(BrokerConfig::default()));
    broker
        .enable_redis_bridge(&config.redis_url, "bot-trading-future")
        .await?;
    let rate_limiter = FallbackRateLimiter::new(
        RedisSlidingWindowRateLimiter::new(redis.clone()),
        InMemoryRateLimiter::default(),
    );

    Ok(build_router_with_state(
        config,
        AppState::new(
            Arc::new(DatabaseGatewayStore::new(database)),
            Arc::new(RedisSessionStore::new(redis)),
            Arc::new(BrokerBotCommandPublisher::new(broker, "api-gateway")),
            Arc::new(rate_limiter),
            AppRuntimeConfig {
                auth: AuthConfig {
                    access_secret: config.jwt_secret.clone(),
                    refresh_secret: config.jwt_refresh_secret.clone(),
                    access_token_ttl: config.access_token_ttl,
                    refresh_token_ttl: config.refresh_token_ttl,
                },
                supported_symbols: config.supported_symbols.clone(),
                rate_limit_window: config.rate_limit_window,
                auth_rate_limit_per_window: config.auth_rate_limit_per_window,
                api_rate_limit_per_window: config.api_rate_limit_per_window,
            },
        ),
    ))
}

fn build_router_with_state(config: &ApiGatewayConfig, state: AppState) -> Router {
    Router::new()
        .route("/health", get(health_handler))
        .route("/market/symbols", get(bots::market_symbols_handler))
        .route("/auth/login", post(auth::login_handler))
        .route("/auth/refresh", post(auth::refresh_handler))
        .route("/auth/logout", post(auth::logout_handler))
        .route(
            "/bots",
            get(bots::list_bots_handler).post(bots::create_bot_handler),
        )
        .route(
            "/bots/{id}",
            get(bots::get_bot_handler)
                .patch(bots::update_bot_handler)
                .delete(bots::delete_bot_handler),
        )
        .route("/bots/{id}/start", post(bots::start_bot_handler))
        .route("/bots/{id}/stop", post(bots::stop_bot_handler))
        .route("/bots/{id}/trades", get(bots::list_bot_trades_handler))
        .route("/bots/{id}/pnl", get(bots::get_bot_pnl_handler))
        .layer(CompressionLayer::new())
        .layer(
            CorsLayer::new()
                .allow_origin(Any)
                .allow_methods([
                    Method::GET,
                    Method::POST,
                    Method::PATCH,
                    Method::DELETE,
                    Method::OPTIONS,
                ])
                .allow_headers(Any),
        )
        .layer(middleware::from_fn_with_state(
            config.request_timeout,
            timeout_middleware,
        ))
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}

async fn health_handler(State(state): State<AppState>) -> Json<ApiResponse<HealthPayload>> {
    Json(ApiResponse::success(HealthPayload {
        service: SERVICE_NAME,
        status: "ok",
        version: SERVICE_VERSION,
        uptime_secs: state.uptime_secs(),
    }))
}

async fn timeout_middleware(
    State(request_timeout): State<Duration>,
    request: axum::extract::Request,
    next: Next,
) -> Response {
    match tokio::time::timeout(request_timeout, next.run(request)).await {
        Ok(response) => response,
        Err(_) => timeout_response().into_response(),
    }
}

fn timeout_response() -> (StatusCode, Json<ErrorResponse>) {
    (
        StatusCode::REQUEST_TIMEOUT,
        Json(ErrorResponse::new(
            "REQUEST_TIMEOUT",
            "request melebihi batas waktu pemrosesan",
        )),
    )
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::Duration};

    use axum::{
        Router,
        body::{Body, to_bytes},
        http::{Method, Request, StatusCode},
        routing::get,
    };
    use broker::{Broker, BrokerConfig, TopicName};
    use chrono::{TimeZone, Utc};
    use rust_decimal::Decimal;
    use serde::de::DeserializeOwned;
    use serde_json::{Value, json};
    use shared::{
        ExchangeKeyRecord, PnlSnapshotRecord, TradeRecord, UserRecord,
        types::bot::{BotCommand, BotCommandAction},
    };
    use tower::ServiceExt;
    use uuid::Uuid;

    use super::{AppRuntimeConfig, AppState, build_router_with_state};
    use crate::{
        auth::{AuthConfig, TokenPairResponse, hash_password_for_tests},
        config::ApiGatewayConfig,
        publisher::BrokerBotCommandPublisher,
        rate_limit::InMemoryRateLimiter,
        response::ApiResponse,
        store::{InMemoryGatewayStore, InMemorySessionStore},
    };

    fn test_config() -> ApiGatewayConfig {
        ApiGatewayConfig {
            request_timeout: Duration::from_secs(30),
            ..ApiGatewayConfig::default()
        }
    }

    fn user_id() -> Uuid {
        Uuid::from_u128(1)
    }

    fn exchange_key_id() -> Uuid {
        Uuid::from_u128(2)
    }

    fn existing_bot_id() -> Uuid {
        Uuid::from_u128(3)
    }

    fn test_state() -> AppState {
        test_state_with_limits(10, 100, Duration::from_secs(60))
    }

    fn test_state_with_limits(auth_limit: u64, api_limit: u64, window: Duration) -> AppState {
        test_state_with_broker(
            Arc::new(Broker::new(BrokerConfig::default())),
            auth_limit,
            api_limit,
            window,
        )
    }

    fn test_state_with_broker(
        broker: Arc<Broker>,
        auth_limit: u64,
        api_limit: u64,
        window: Duration,
    ) -> AppState {
        let now = Utc
            .with_ymd_and_hms(2026, 6, 8, 10, 0, 0)
            .single()
            .expect("valid timestamp");

        let store = InMemoryGatewayStore::default()
            .with_user(UserRecord {
                id: user_id(),
                email: "alice@example.com".to_string(),
                password_hash: hash_password_for_tests("secret-password"),
                created_at: now,
                is_active: true,
            })
            .with_exchange_key(ExchangeKeyRecord {
                id: exchange_key_id(),
                user_id: user_id(),
                exchange: "binance".to_string(),
                label: "main".to_string(),
                api_key_enc: "enc-key".to_string(),
                api_secret_enc: "enc-secret".to_string(),
                is_testnet: true,
                created_at: now,
            })
            .with_bot(shared::BotRecord {
                id: existing_bot_id(),
                user_id: user_id(),
                exchange_key_id: exchange_key_id(),
                name: "bot-awal".to_string(),
                exchange: "binance".to_string(),
                symbol: "BTCUSDT".to_string(),
                strategy: "grid".to_string(),
                config: json!({ "grid_count": 4 }),
                risk_config: json!({ "max_drawdown_pct": 5 }),
                status: "stopped".to_string(),
                created_at: now,
                updated_at: now,
            })
            .with_trades(
                existing_bot_id(),
                vec![TradeRecord {
                    id: Uuid::new_v4(),
                    bot_id: existing_bot_id(),
                    user_id: user_id(),
                    exchange: "binance".to_string(),
                    symbol: "BTCUSDT".to_string(),
                    order_id: "order-1".to_string(),
                    side: "buy".to_string(),
                    qty: Decimal::ONE,
                    price: Decimal::from(100u32),
                    fee: Decimal::from(1u32),
                    fee_asset: "USDT".to_string(),
                    realized_pnl: Some(Decimal::from(10u32)),
                    strategy: "grid".to_string(),
                    executed_at: now,
                }],
            )
            .with_pnl(PnlSnapshotRecord {
                bot_id: existing_bot_id(),
                user_id: user_id(),
                equity: Decimal::from(1010u32),
                unrealized_pnl: Decimal::ZERO,
                realized_pnl: Decimal::from(10u32),
                drawdown_pct: Decimal::ZERO,
                snapshot_at: now,
            });

        AppState::new(
            Arc::new(store),
            Arc::new(InMemorySessionStore::default()),
            Arc::new(BrokerBotCommandPublisher::new(broker, "api-gateway-test")),
            Arc::new(InMemoryRateLimiter::default()),
            AppRuntimeConfig {
                auth: AuthConfig {
                    access_secret: "access-secret".to_string(),
                    refresh_secret: "refresh-secret".to_string(),
                    access_token_ttl: Duration::from_secs(900),
                    refresh_token_ttl: Duration::from_secs(86400),
                },
                supported_symbols: vec![
                    "BTCUSDT".to_string(),
                    "ETHUSDT".to_string(),
                    "SOLUSDT".to_string(),
                ],
                rate_limit_window: window,
                auth_rate_limit_per_window: auth_limit,
                api_rate_limit_per_window: api_limit,
            },
        )
    }

    fn test_router() -> Router {
        build_router_with_state(&test_config(), test_state())
    }

    fn test_router_with_broker() -> (Router, Arc<Broker>) {
        let broker = Arc::new(Broker::new(BrokerConfig::default()));
        (
            build_router_with_state(
                &test_config(),
                test_state_with_broker(Arc::clone(&broker), 10, 100, Duration::from_secs(60)),
            ),
            broker,
        )
    }

    async fn read_json<T: DeserializeOwned>(response: axum::response::Response) -> T {
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body should read");
        serde_json::from_slice(&body).expect("json body should deserialize")
    }

    async fn login_and_get_tokens(app: &Router) -> TokenPairResponse {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/auth/login")
                    .method(Method::POST)
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "email": "alice@example.com",
                            "password": "secret-password"
                        })
                        .to_string(),
                    ))
                    .expect("request should build"),
            )
            .await
            .expect("request should succeed");
        assert_eq!(response.status(), StatusCode::OK);
        let payload: ApiResponse<TokenPairResponse> = read_json(response).await;
        payload.data
    }

    #[tokio::test]
    async fn health_endpoint_returns_ok_payload() {
        let app = build_router_with_state(
            &test_config(),
            AppState::new(
                Arc::new(InMemoryGatewayStore::default()),
                Arc::new(InMemorySessionStore::default()),
                Arc::new(BrokerBotCommandPublisher::new(
                    Arc::new(Broker::new(BrokerConfig::default())),
                    "api-gateway-test",
                )),
                Arc::new(InMemoryRateLimiter::default()),
                AppRuntimeConfig {
                    auth: AuthConfig {
                        access_secret: "access-secret".to_string(),
                        refresh_secret: "refresh-secret".to_string(),
                        access_token_ttl: Duration::from_secs(900),
                        refresh_token_ttl: Duration::from_secs(86400),
                    },
                    supported_symbols: vec!["BTCUSDT".to_string()],
                    rate_limit_window: Duration::from_secs(60),
                    auth_rate_limit_per_window: 10,
                    api_rate_limit_per_window: 100,
                },
            ),
        );

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/health")
                    .method(Method::GET)
                    .body(Body::empty())
                    .expect("request should build"),
            )
            .await
            .expect("request should succeed");

        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn cors_preflight_returns_allow_origin_header() {
        let app = test_router();

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/health")
                    .method(Method::OPTIONS)
                    .header("origin", "http://localhost:3000")
                    .header("access-control-request-method", "GET")
                    .body(Body::empty())
                    .expect("request should build"),
            )
            .await
            .expect("request should succeed");

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response
                .headers()
                .get("access-control-allow-origin")
                .expect("cors header should exist"),
            "*"
        );
    }

    #[tokio::test]
    async fn timeout_layer_returns_request_timeout() {
        async fn slow_handler() -> &'static str {
            tokio::time::sleep(Duration::from_millis(50)).await;
            "slow"
        }

        let app = Router::new()
            .route("/slow", get(slow_handler))
            .layer(axum::middleware::from_fn_with_state(
                Duration::from_millis(10),
                super::timeout_middleware,
            ))
            .with_state(test_state());

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/slow")
                    .method(Method::GET)
                    .body(Body::empty())
                    .expect("request should build"),
            )
            .await
            .expect("request should succeed");

        assert_eq!(response.status(), StatusCode::REQUEST_TIMEOUT);
    }

    #[tokio::test]
    async fn login_returns_token_pair_and_protected_list_bots_works() {
        let app = test_router();
        let tokens = login_and_get_tokens(&app).await;

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/bots")
                    .method(Method::GET)
                    .header("authorization", format!("Bearer {}", tokens.access_token))
                    .body(Body::empty())
                    .expect("request should build"),
            )
            .await
            .expect("request should succeed");

        assert_eq!(response.status(), StatusCode::OK);
        let payload: ApiResponse<Vec<Value>> = read_json(response).await;
        assert_eq!(payload.data.len(), 1);
    }

    #[tokio::test]
    async fn refresh_rotates_session_and_logout_invalidates_access() {
        let app = test_router();
        let tokens = login_and_get_tokens(&app).await;

        let refresh_response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/auth/refresh")
                    .method(Method::POST)
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({ "refresh_token": tokens.refresh_token }).to_string(),
                    ))
                    .expect("request should build"),
            )
            .await
            .expect("request should succeed");
        assert_eq!(refresh_response.status(), StatusCode::OK);
        let refreshed: ApiResponse<TokenPairResponse> = read_json(refresh_response).await;

        let logout_response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/auth/logout")
                    .method(Method::POST)
                    .header(
                        "authorization",
                        format!("Bearer {}", refreshed.data.access_token),
                    )
                    .body(Body::empty())
                    .expect("request should build"),
            )
            .await
            .expect("request should succeed");
        assert_eq!(logout_response.status(), StatusCode::OK);

        let denied = app
            .oneshot(
                Request::builder()
                    .uri("/bots")
                    .method(Method::GET)
                    .header(
                        "authorization",
                        format!("Bearer {}", refreshed.data.access_token),
                    )
                    .body(Body::empty())
                    .expect("request should build"),
            )
            .await
            .expect("request should succeed");
        assert_eq!(denied.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn create_update_start_stop_and_query_bot_endpoints_work() {
        let app = test_router();
        let tokens = login_and_get_tokens(&app).await;

        let create_response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/bots")
                    .method(Method::POST)
                    .header("authorization", format!("Bearer {}", tokens.access_token))
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "exchange_key_id": exchange_key_id(),
                            "name": "bot-baru",
                            "exchange": "binance",
                            "symbol": "ETHUSDT",
                            "strategy": "grid",
                            "config": { "grid_count": 6 },
                            "risk_config": { "max_drawdown_pct": 4 }
                        })
                        .to_string(),
                    ))
                    .expect("request should build"),
            )
            .await
            .expect("request should succeed");
        assert_eq!(create_response.status(), StatusCode::OK);
        let created: ApiResponse<Value> = read_json(create_response).await;
        let bot_id = created.data["id"]
            .as_str()
            .expect("bot id should exist")
            .to_string();

        let update_response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("/bots/{bot_id}"))
                    .method(Method::PATCH)
                    .header("authorization", format!("Bearer {}", tokens.access_token))
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "name": "bot-baru-v2",
                            "config": { "grid_count": 8 }
                        })
                        .to_string(),
                    ))
                    .expect("request should build"),
            )
            .await
            .expect("request should succeed");
        assert_eq!(update_response.status(), StatusCode::OK);

        let start_response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("/bots/{bot_id}/start"))
                    .method(Method::POST)
                    .header("authorization", format!("Bearer {}", tokens.access_token))
                    .body(Body::empty())
                    .expect("request should build"),
            )
            .await
            .expect("request should succeed");
        assert_eq!(start_response.status(), StatusCode::OK);

        let detail_response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("/bots/{bot_id}"))
                    .method(Method::GET)
                    .header("authorization", format!("Bearer {}", tokens.access_token))
                    .body(Body::empty())
                    .expect("request should build"),
            )
            .await
            .expect("request should succeed");
        assert_eq!(detail_response.status(), StatusCode::OK);

        let stop_response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("/bots/{bot_id}/stop"))
                    .method(Method::POST)
                    .header("authorization", format!("Bearer {}", tokens.access_token))
                    .body(Body::empty())
                    .expect("request should build"),
            )
            .await
            .expect("request should succeed");
        assert_eq!(stop_response.status(), StatusCode::OK);

        let delete_response = app
            .oneshot(
                Request::builder()
                    .uri(format!("/bots/{bot_id}"))
                    .method(Method::DELETE)
                    .header("authorization", format!("Bearer {}", tokens.access_token))
                    .body(Body::empty())
                    .expect("request should build"),
            )
            .await
            .expect("request should succeed");
        assert_eq!(delete_response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn bot_trades_and_pnl_endpoints_return_user_data() {
        let app = test_router();
        let tokens = login_and_get_tokens(&app).await;
        let bot_id = existing_bot_id();

        let trades_response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("/bots/{bot_id}/trades"))
                    .method(Method::GET)
                    .header("authorization", format!("Bearer {}", tokens.access_token))
                    .body(Body::empty())
                    .expect("request should build"),
            )
            .await
            .expect("request should succeed");
        assert_eq!(trades_response.status(), StatusCode::OK);

        let pnl_response = app
            .oneshot(
                Request::builder()
                    .uri(format!("/bots/{bot_id}/pnl"))
                    .method(Method::GET)
                    .header("authorization", format!("Bearer {}", tokens.access_token))
                    .body(Body::empty())
                    .expect("request should build"),
            )
            .await
            .expect("request should succeed");
        assert_eq!(pnl_response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn auth_rate_limit_returns_429_and_retry_after_header() {
        let config = ApiGatewayConfig {
            auth_rate_limit_per_window: 2,
            rate_limit_window: Duration::from_secs(2),
            ..test_config()
        };
        let app = build_router_with_state(
            &config,
            test_state_with_limits(2, 100, Duration::from_secs(2)),
        );

        for _ in 0..2 {
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .uri("/auth/login")
                        .method(Method::POST)
                        .header("content-type", "application/json")
                        .body(Body::from(
                            json!({
                                "email": "alice@example.com",
                                "password": "secret-password"
                            })
                            .to_string(),
                        ))
                        .expect("request should build"),
                )
                .await
                .expect("request should succeed");
            assert_eq!(response.status(), StatusCode::OK);
        }

        let limited = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/auth/login")
                    .method(Method::POST)
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "email": "alice@example.com",
                            "password": "secret-password"
                        })
                        .to_string(),
                    ))
                    .expect("request should build"),
            )
            .await
            .expect("request should succeed");

        assert_eq!(limited.status(), StatusCode::TOO_MANY_REQUESTS);
        assert!(limited.headers().get("retry-after").is_some());

        let isolated = app
            .oneshot(
                Request::builder()
                    .uri("/auth/login")
                    .method(Method::POST)
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "email": "bob@example.com",
                            "password": "whatever"
                        })
                        .to_string(),
                    ))
                    .expect("request should build"),
            )
            .await
            .expect("request should succeed");
        assert_eq!(isolated.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn auth_rate_limit_window_expires_and_allows_request_again() {
        let config = ApiGatewayConfig {
            auth_rate_limit_per_window: 1,
            rate_limit_window: Duration::from_secs(2),
            ..test_config()
        };
        let app = build_router_with_state(
            &config,
            test_state_with_limits(1, 100, Duration::from_secs(2)),
        );

        let first = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/auth/login")
                    .method(Method::POST)
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "email": "alice@example.com",
                            "password": "secret-password"
                        })
                        .to_string(),
                    ))
                    .expect("request should build"),
            )
            .await
            .expect("request should succeed");
        assert_eq!(first.status(), StatusCode::OK);

        let limited = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/auth/login")
                    .method(Method::POST)
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "email": "alice@example.com",
                            "password": "secret-password"
                        })
                        .to_string(),
                    ))
                    .expect("request should build"),
            )
            .await
            .expect("request should succeed");
        assert_eq!(limited.status(), StatusCode::TOO_MANY_REQUESTS);

        tokio::time::sleep(Duration::from_millis(2100)).await;

        let allowed_again = app
            .oneshot(
                Request::builder()
                    .uri("/auth/login")
                    .method(Method::POST)
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "email": "alice@example.com",
                            "password": "secret-password"
                        })
                        .to_string(),
                    ))
                    .expect("request should build"),
            )
            .await
            .expect("request should succeed");
        assert_eq!(allowed_again.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn bot_management_endpoints_publish_lifecycle_commands_to_broker() {
        let (app, broker) = test_router_with_broker();
        let mut commands = broker
            .subscribe(TopicName::BotCommand)
            .expect("bot command subscription should work");
        let tokens = login_and_get_tokens(&app).await;

        let create_response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/bots")
                    .method(Method::POST)
                    .header("authorization", format!("Bearer {}", tokens.access_token))
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "exchange_key_id": exchange_key_id(),
                            "name": "bot-publisher",
                            "exchange": "binance",
                            "symbol": "ETHUSDT",
                            "strategy": "grid",
                            "config": { "grid_count": 6 },
                            "risk_config": { "max_drawdown_pct": 4 }
                        })
                        .to_string(),
                    ))
                    .expect("request should build"),
            )
            .await
            .expect("request should succeed");
        assert_eq!(create_response.status(), StatusCode::OK);
        let created: ApiResponse<Value> = read_json(create_response).await;
        let bot_id = created.data["id"]
            .as_str()
            .expect("bot id should exist")
            .to_string();

        let create_message = commands.recv().await.expect("create command should arrive");
        let create_command: BotCommand =
            serde_json::from_value(create_message.payload).expect("payload should deserialize");
        assert_eq!(create_command.action, BotCommandAction::Create);
        assert_eq!(create_command.symbol.as_deref(), Some("ETHUSDT"));

        let start_response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("/bots/{bot_id}/start"))
                    .method(Method::POST)
                    .header("authorization", format!("Bearer {}", tokens.access_token))
                    .body(Body::empty())
                    .expect("request should build"),
            )
            .await
            .expect("request should succeed");
        assert_eq!(start_response.status(), StatusCode::OK);
        let start_message = commands.recv().await.expect("start command should arrive");
        let start_command: BotCommand =
            serde_json::from_value(start_message.payload).expect("payload should deserialize");
        assert_eq!(start_command.action, BotCommandAction::Start);

        let stop_response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("/bots/{bot_id}/stop"))
                    .method(Method::POST)
                    .header("authorization", format!("Bearer {}", tokens.access_token))
                    .body(Body::empty())
                    .expect("request should build"),
            )
            .await
            .expect("request should succeed");
        assert_eq!(stop_response.status(), StatusCode::OK);
        let stop_message = commands.recv().await.expect("stop command should arrive");
        let stop_command: BotCommand =
            serde_json::from_value(stop_message.payload).expect("payload should deserialize");
        assert_eq!(stop_command.action, BotCommandAction::Stop);

        let delete_response = app
            .oneshot(
                Request::builder()
                    .uri(format!("/bots/{bot_id}"))
                    .method(Method::DELETE)
                    .header("authorization", format!("Bearer {}", tokens.access_token))
                    .body(Body::empty())
                    .expect("request should build"),
            )
            .await
            .expect("request should succeed");
        assert_eq!(delete_response.status(), StatusCode::OK);
        let delete_message = commands.recv().await.expect("delete command should arrive");
        let delete_command: BotCommand =
            serde_json::from_value(delete_message.payload).expect("payload should deserialize");
        assert_eq!(delete_command.action, BotCommandAction::Delete);
    }
}
