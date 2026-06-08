use axum::{
    Json,
    http::{HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use shared::AppError;

use crate::response::ErrorResponse;

#[derive(Debug)]
pub enum ApiError {
    App(AppError),
    RateLimited {
        message: String,
        retry_after_secs: u64,
    },
}

impl From<AppError> for ApiError {
    fn from(value: AppError) -> Self {
        Self::App(value)
    }
}

impl From<anyhow::Error> for ApiError {
    fn from(value: anyhow::Error) -> Self {
        Self::App(AppError::Internal(value.to_string()))
    }
}

impl ApiError {
    pub fn rate_limited(message: impl Into<String>, retry_after_secs: u64) -> Self {
        Self::RateLimited {
            message: message.into(),
            retry_after_secs,
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        match self {
            Self::App(error) => {
                let (status, code) = match &error {
                    AppError::Config(_) => (StatusCode::INTERNAL_SERVER_ERROR, "CONFIG_ERROR"),
                    AppError::InvalidInput(_) => (StatusCode::BAD_REQUEST, "INVALID_INPUT"),
                    AppError::NotFound(_) => (StatusCode::NOT_FOUND, "NOT_FOUND"),
                    AppError::Authentication(_) => {
                        (StatusCode::UNAUTHORIZED, "AUTHENTICATION_FAILED")
                    }
                    AppError::Authorization(_) => (StatusCode::FORBIDDEN, "AUTHORIZATION_FAILED"),
                    AppError::Database(_) => (StatusCode::INTERNAL_SERVER_ERROR, "DATABASE_ERROR"),
                    AppError::Cache(_) => (StatusCode::INTERNAL_SERVER_ERROR, "CACHE_ERROR"),
                    AppError::Broker(_) => (StatusCode::BAD_GATEWAY, "BROKER_ERROR"),
                    AppError::ExternalService(_) => {
                        (StatusCode::BAD_GATEWAY, "EXTERNAL_SERVICE_ERROR")
                    }
                    AppError::Serialization(_) => {
                        (StatusCode::INTERNAL_SERVER_ERROR, "SERIALIZATION_ERROR")
                    }
                    AppError::Timeout(_) => (StatusCode::REQUEST_TIMEOUT, "TIMEOUT"),
                    AppError::Internal(_) => (StatusCode::INTERNAL_SERVER_ERROR, "INTERNAL_ERROR"),
                };

                (status, Json(ErrorResponse::new(code, error.to_string()))).into_response()
            }
            Self::RateLimited {
                message,
                retry_after_secs,
            } => {
                let mut response = (
                    StatusCode::TOO_MANY_REQUESTS,
                    Json(ErrorResponse::new("RATE_LIMITED", message)),
                )
                    .into_response();
                response.headers_mut().insert(
                    header::RETRY_AFTER,
                    HeaderValue::from_str(&retry_after_secs.to_string())
                        .unwrap_or_else(|_| HeaderValue::from_static("1")),
                );
                response
            }
        }
    }
}

pub type ApiResult<T> = Result<T, ApiError>;
