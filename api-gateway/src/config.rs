use std::{
    env,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    time::Duration,
};

use anyhow::{Context, Result};

const DEFAULT_API_GATEWAY_PORT: u16 = 8080;
const DEFAULT_REQUEST_TIMEOUT_SECS: u64 = 30;
const DEFAULT_ACCESS_TOKEN_TTL_SECS: u64 = 15 * 60;
const DEFAULT_REFRESH_TOKEN_TTL_SECS: u64 = 7 * 24 * 60 * 60;
const DEFAULT_SUPPORTED_SYMBOLS: &str = "BTCUSDT,ETHUSDT,SOLUSDT";
const DEFAULT_RATE_LIMIT_WINDOW_SECS: u64 = 60;
const DEFAULT_AUTH_RATE_LIMIT_PER_WINDOW: u64 = 10;
const DEFAULT_API_RATE_LIMIT_PER_WINDOW: u64 = 100;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiGatewayConfig {
    pub bind_addr: SocketAddr,
    pub request_timeout: Duration,
    pub database_url: String,
    pub redis_url: String,
    pub jwt_secret: String,
    pub jwt_refresh_secret: String,
    pub access_token_ttl: Duration,
    pub refresh_token_ttl: Duration,
    pub supported_symbols: Vec<String>,
    pub rate_limit_window: Duration,
    pub auth_rate_limit_per_window: u64,
    pub api_rate_limit_per_window: u64,
}

impl ApiGatewayConfig {
    pub fn from_env() -> Result<Self> {
        let defaults = Self::default();
        let port = read_env_u16("API_GATEWAY_PORT")?.unwrap_or(defaults.bind_addr.port());
        let timeout_secs = read_env_u64("API_GATEWAY_REQUEST_TIMEOUT_SECS")?
            .unwrap_or(defaults.request_timeout.as_secs());
        let access_token_ttl = read_env_u64("API_GATEWAY_ACCESS_TOKEN_TTL_SECS")?
            .unwrap_or(defaults.access_token_ttl.as_secs());
        let refresh_token_ttl = read_env_u64("API_GATEWAY_REFRESH_TOKEN_TTL_SECS")?
            .unwrap_or(defaults.refresh_token_ttl.as_secs());
        let rate_limit_window = read_env_u64("API_GATEWAY_RATE_LIMIT_WINDOW_SECS")?
            .unwrap_or(defaults.rate_limit_window.as_secs());
        let supported_symbols = env::var("SUPPORTED_MARKET_SYMBOLS")
            .unwrap_or_else(|_| DEFAULT_SUPPORTED_SYMBOLS.to_string())
            .split(',')
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(ToOwned::to_owned)
            .collect::<Vec<_>>();

        Ok(Self {
            bind_addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), port),
            request_timeout: Duration::from_secs(timeout_secs),
            database_url: read_required_env("DATABASE_URL")?,
            redis_url: read_required_env("REDIS_URL")?,
            jwt_secret: read_required_env("JWT_SECRET")?,
            jwt_refresh_secret: read_required_env("JWT_REFRESH_SECRET")?,
            access_token_ttl: Duration::from_secs(access_token_ttl),
            refresh_token_ttl: Duration::from_secs(refresh_token_ttl),
            supported_symbols,
            rate_limit_window: Duration::from_secs(rate_limit_window),
            auth_rate_limit_per_window: read_env_u64("API_GATEWAY_AUTH_RATE_LIMIT_PER_WINDOW")?
                .unwrap_or(defaults.auth_rate_limit_per_window),
            api_rate_limit_per_window: read_env_u64("API_GATEWAY_API_RATE_LIMIT_PER_WINDOW")?
                .unwrap_or(defaults.api_rate_limit_per_window),
        })
    }
}

fn read_env_u16(key: &str) -> Result<Option<u16>> {
    env::var(key)
        .ok()
        .map(|value| {
            value
                .parse::<u16>()
                .with_context(|| format!("invalid {key} value: {value}"))
        })
        .transpose()
}

fn read_env_u64(key: &str) -> Result<Option<u64>> {
    env::var(key)
        .ok()
        .map(|value| {
            value
                .parse::<u64>()
                .with_context(|| format!("invalid {key} value: {value}"))
        })
        .transpose()
}

fn read_required_env(key: &str) -> Result<String> {
    env::var(key).with_context(|| format!("missing required environment variable {key}"))
}

impl Default for ApiGatewayConfig {
    fn default() -> Self {
        Self {
            bind_addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), DEFAULT_API_GATEWAY_PORT),
            request_timeout: Duration::from_secs(DEFAULT_REQUEST_TIMEOUT_SECS),
            database_url: "postgres://trader:trader_secret@localhost:5432/trading_platform"
                .to_string(),
            redis_url: "redis://localhost:6379".to_string(),
            jwt_secret: "replace-with-user-jwt-secret".to_string(),
            jwt_refresh_secret: "replace-with-user-refresh-secret".to_string(),
            access_token_ttl: Duration::from_secs(DEFAULT_ACCESS_TOKEN_TTL_SECS),
            refresh_token_ttl: Duration::from_secs(DEFAULT_REFRESH_TOKEN_TTL_SECS),
            supported_symbols: DEFAULT_SUPPORTED_SYMBOLS
                .split(',')
                .map(ToOwned::to_owned)
                .collect(),
            rate_limit_window: Duration::from_secs(DEFAULT_RATE_LIMIT_WINDOW_SECS),
            auth_rate_limit_per_window: DEFAULT_AUTH_RATE_LIMIT_PER_WINDOW,
            api_rate_limit_per_window: DEFAULT_API_RATE_LIMIT_PER_WINDOW,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::ApiGatewayConfig;

    #[test]
    fn default_config_matches_blueprint_port_and_timeout() {
        let config = ApiGatewayConfig::default();

        assert_eq!(config.bind_addr.port(), 8080);
        assert_eq!(config.request_timeout.as_secs(), 30);
        assert_eq!(config.access_token_ttl.as_secs(), 900);
        assert_eq!(config.refresh_token_ttl.as_secs(), 604_800);
        assert_eq!(config.rate_limit_window.as_secs(), 60);
        assert_eq!(config.auth_rate_limit_per_window, 10);
        assert_eq!(config.api_rate_limit_per_window, 100);
        assert_eq!(
            config.supported_symbols,
            vec!["BTCUSDT", "ETHUSDT", "SOLUSDT"]
        );
    }
}
