use std::time::Duration;

use argon2::{
    Argon2, PasswordHash, PasswordHasher, PasswordVerifier,
    password_hash::{SaltString, rand_core::OsRng},
};
use axum::{
    Json,
    extract::{FromRef, FromRequestParts, State},
    http::{StatusCode, request::Parts},
};
use chrono::Utc;
use jsonwebtoken::{DecodingKey, EncodingKey, Header, Validation, decode, encode};
use serde::{Deserialize, Serialize};
use shared::{AppError, AppResult};
use uuid::Uuid;

use crate::{
    app::AppState,
    error::{ApiError, ApiResult},
    rate_limit::enforce_auth_rate_limit,
    response::ApiResponse,
    store::SessionRecord,
};

#[derive(Debug, Clone)]
pub struct AuthConfig {
    pub access_secret: String,
    pub refresh_secret: String,
    pub access_token_ttl: Duration,
    pub refresh_token_ttl: Duration,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct AccessClaims {
    sub: Uuid,
    email: String,
    sid: String,
    exp: i64,
    iat: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RefreshClaims {
    sub: Uuid,
    sid: String,
    rid: Uuid,
    exp: i64,
    iat: i64,
}

#[derive(Debug, Deserialize)]
pub struct LoginRequest {
    pub email: String,
    pub password: String,
}

#[derive(Debug, Deserialize)]
pub struct RefreshRequest {
    pub refresh_token: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct TokenPairResponse {
    pub access_token: String,
    pub refresh_token: String,
    pub token_type: String,
    pub expires_in: u64,
}

#[derive(Debug, Clone)]
pub struct AuthenticatedUser {
    pub user_id: Uuid,
    pub email: String,
    pub session_id: String,
}

pub async fn login_handler(
    State(state): State<AppState>,
    Json(payload): Json<LoginRequest>,
) -> ApiResult<Json<ApiResponse<TokenPairResponse>>> {
    let subject = format!("email:{}", payload.email.trim().to_ascii_lowercase());
    enforce_auth_rate_limit(&state, subject).await?;

    let user = state
        .store
        .find_user_by_email(payload.email.trim())
        .await?
        .ok_or_else(|| AppError::Authentication("email atau password tidak valid".to_string()))?;

    if !user.is_active {
        return Err(ApiError::from(AppError::Authorization(
            "akun pengguna tidak aktif".to_string(),
        )));
    }

    verify_password(&payload.password, &user.password_hash)?;

    let session_id = Uuid::new_v4().to_string();
    let token_pair = issue_token_pair(
        &state.auth,
        &SessionRecord {
            user_id: user.id,
            email: user.email.clone(),
            refresh_token_id: Uuid::new_v4(),
        },
        &session_id,
    )?;

    let refresh_claims = decode_refresh_claims(&state.auth, &token_pair.refresh_token)?;
    state
        .sessions
        .set_session(
            &session_id,
            &SessionRecord {
                user_id: user.id,
                email: user.email,
                refresh_token_id: refresh_claims.rid,
            },
            state.auth.refresh_token_ttl,
        )
        .await?;

    Ok(Json(ApiResponse::success(token_pair)))
}

pub async fn refresh_handler(
    State(state): State<AppState>,
    Json(payload): Json<RefreshRequest>,
) -> ApiResult<Json<ApiResponse<TokenPairResponse>>> {
    enforce_auth_rate_limit(&state, format!("refresh:{}", payload.refresh_token.trim())).await?;

    let claims = decode_refresh_claims(&state.auth, &payload.refresh_token)?;
    let session = state
        .sessions
        .get_session(&claims.sid)
        .await?
        .ok_or_else(|| AppError::Authentication("refresh session tidak ditemukan".to_string()))?;

    if session.user_id != claims.sub || session.refresh_token_id != claims.rid {
        return Err(ApiError::from(AppError::Authentication(
            "refresh token tidak valid".to_string(),
        )));
    }

    let token_pair = issue_token_pair(
        &state.auth,
        &SessionRecord {
            user_id: session.user_id,
            email: session.email.clone(),
            refresh_token_id: Uuid::new_v4(),
        },
        &claims.sid,
    )?;
    let new_refresh_claims = decode_refresh_claims(&state.auth, &token_pair.refresh_token)?;

    state
        .sessions
        .set_session(
            &claims.sid,
            &SessionRecord {
                user_id: session.user_id,
                email: session.email,
                refresh_token_id: new_refresh_claims.rid,
            },
            state.auth.refresh_token_ttl,
        )
        .await?;

    Ok(Json(ApiResponse::success(token_pair)))
}

pub async fn logout_handler(
    State(state): State<AppState>,
    authenticated_user: AuthenticatedUser,
) -> ApiResult<(StatusCode, Json<ApiResponse<serde_json::Value>>)> {
    enforce_auth_rate_limit(&state, format!("logout:{}", authenticated_user.user_id)).await?;

    let deleted = state
        .sessions
        .delete_session(&authenticated_user.session_id)
        .await?;

    Ok((
        StatusCode::OK,
        Json(ApiResponse::success(serde_json::json!({
            "logged_out": deleted
        }))),
    ))
}

impl<S> FromRequestParts<S> for AuthenticatedUser
where
    AppState: axum::extract::FromRef<S>,
    S: Send + Sync,
{
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        let app_state = AppState::from_ref(state);
        let authorization = parts
            .headers
            .get(axum::http::header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .ok_or_else(|| {
                AppError::Authentication("header authorization wajib ada".to_string())
            })?;
        let token = authorization.strip_prefix("Bearer ").ok_or_else(|| {
            AppError::Authentication("format bearer token tidak valid".to_string())
        })?;

        let claims = decode_access_claims(&app_state.auth, token)?;
        let session = app_state
            .sessions
            .get_session(&claims.sid)
            .await?
            .ok_or_else(|| {
                AppError::Authentication("session login sudah tidak aktif".to_string())
            })?;

        if session.user_id != claims.sub {
            return Err(ApiError::from(AppError::Authentication(
                "session login tidak cocok dengan token".to_string(),
            )));
        }

        Ok(Self {
            user_id: claims.sub,
            email: claims.email,
            session_id: claims.sid,
        })
    }
}

pub fn hash_password_for_tests(password: &str) -> String {
    let salt = SaltString::generate(&mut OsRng);
    Argon2::default()
        .hash_password(password.as_bytes(), &salt)
        .expect("hashing should succeed")
        .to_string()
}

fn verify_password(password: &str, password_hash: &str) -> AppResult<()> {
    let parsed_hash = PasswordHash::new(password_hash)
        .map_err(|_| AppError::Authentication("email atau password tidak valid".to_string()))?;
    Argon2::default()
        .verify_password(password.as_bytes(), &parsed_hash)
        .map_err(|_| AppError::Authentication("email atau password tidak valid".to_string()))
}

fn issue_token_pair(
    auth: &AuthConfig,
    session: &SessionRecord,
    session_id: &str,
) -> AppResult<TokenPairResponse> {
    let now = Utc::now();
    let access_claims = AccessClaims {
        sub: session.user_id,
        email: session.email.clone(),
        sid: session_id.to_string(),
        iat: now.timestamp(),
        exp: (now
            + chrono::Duration::from_std(auth.access_token_ttl)
                .map_err(|error| AppError::Config(format!("invalid access token ttl: {error}")))?)
        .timestamp(),
    };
    let refresh_claims = RefreshClaims {
        sub: session.user_id,
        sid: session_id.to_string(),
        rid: session.refresh_token_id,
        iat: now.timestamp(),
        exp: (now
            + chrono::Duration::from_std(auth.refresh_token_ttl).map_err(|error| {
                AppError::Config(format!("invalid refresh token ttl: {error}"))
            })?)
        .timestamp(),
    };

    let access_token = encode(
        &Header::default(),
        &access_claims,
        &EncodingKey::from_secret(auth.access_secret.as_bytes()),
    )
    .map_err(|error| AppError::Authentication(error.to_string()))?;
    let refresh_token = encode(
        &Header::default(),
        &refresh_claims,
        &EncodingKey::from_secret(auth.refresh_secret.as_bytes()),
    )
    .map_err(|error| AppError::Authentication(error.to_string()))?;

    Ok(TokenPairResponse {
        access_token,
        refresh_token,
        token_type: "Bearer".to_string(),
        expires_in: auth.access_token_ttl.as_secs(),
    })
}

fn decode_access_claims(auth: &AuthConfig, token: &str) -> AppResult<AccessClaims> {
    decode::<AccessClaims>(
        token,
        &DecodingKey::from_secret(auth.access_secret.as_bytes()),
        &Validation::default(),
    )
    .map(|data| data.claims)
    .map_err(|_| AppError::Authentication("access token tidak valid".to_string()))
}

fn decode_refresh_claims(auth: &AuthConfig, token: &str) -> AppResult<RefreshClaims> {
    decode::<RefreshClaims>(
        token,
        &DecodingKey::from_secret(auth.refresh_secret.as_bytes()),
        &Validation::default(),
    )
    .map(|data| data.claims)
    .map_err(|_| AppError::Authentication("refresh token tidak valid".to_string()))
}
