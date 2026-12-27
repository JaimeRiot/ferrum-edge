use http::StatusCode;
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Standard NestJS HTTP error payload format for exact contract parity.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct NestErrorBody {
    pub message: NestErrorMessage,
    pub error: String,
    #[serde(rename = "statusCode")]
    pub status_code: u16,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(untagged)]
pub enum NestErrorMessage {
    Single(String),
    List(Vec<String>),
}

#[derive(Debug, Error)]
pub enum FerrumError {
    #[error("validation failed")]
    Validation(Vec<String>),

    #[error("unauthorized: {0}")]
    Unauthorized(String),

    #[error("forbidden: {0}")]
    Forbidden(String),

    #[error("not found: {0}")]
    NotFound(String),

    #[error("rate limit exceeded")]
    RateLimited { retry_after_secs: u64 },

    #[error("upstream error: {0}")]
    Upstream(String),

    #[error("upstream timeout")]
    UpstreamTimeout,

    #[error("database error: {0}")]
    Database(String),

    #[error("manifest error: {0}")]
    Manifest(String),

    #[error("internal error: {0}")]
    Internal(String),
}

impl FerrumError {
    pub fn status_code(&self) -> StatusCode {
        match self {
            Self::Validation(_) => StatusCode::BAD_REQUEST,
            Self::Unauthorized(_) => StatusCode::UNAUTHORIZED,
            Self::Forbidden(_) => StatusCode::FORBIDDEN,
            Self::NotFound(_) => StatusCode::NOT_FOUND,
            Self::RateLimited { .. } => StatusCode::TOO_MANY_REQUESTS,
            Self::Upstream(_) => StatusCode::BAD_GATEWAY,
            Self::UpstreamTimeout => StatusCode::GATEWAY_TIMEOUT,
            Self::Database(_) | Self::Manifest(_) | Self::Internal(_) => {
                StatusCode::INTERNAL_SERVER_ERROR
            }
        }
    }

    pub fn to_nest_body(&self) -> NestErrorBody {
        let status = self.status_code();
        match self {
            Self::Validation(messages) => NestErrorBody {
                message: NestErrorMessage::List(messages.clone()),
                error: "Bad Request".to_string(),
                status_code: status.as_u16(),
            },
            Self::Unauthorized(msg) => NestErrorBody {
                message: NestErrorMessage::Single(msg.clone()),
                error: "Unauthorized".to_string(),
                status_code: status.as_u16(),
            },
            Self::Forbidden(msg) => NestErrorBody {
                message: NestErrorMessage::Single(msg.clone()),
                error: "Forbidden".to_string(),
                status_code: status.as_u16(),
            },
            Self::NotFound(msg) => NestErrorBody {
                message: NestErrorMessage::Single(msg.clone()),
                error: "Not Found".to_string(),
                status_code: status.as_u16(),
            },
            Self::RateLimited { .. } => NestErrorBody {
                message: NestErrorMessage::Single("ThrottlerException: Too Many Requests".into()),
                error: "Too Many Requests".to_string(),
                status_code: status.as_u16(),
            },
            Self::Upstream(msg) => NestErrorBody {
                message: NestErrorMessage::Single(msg.clone()),
                error: "Bad Gateway".to_string(),
                status_code: status.as_u16(),
            },
            Self::UpstreamTimeout => NestErrorBody {
                message: NestErrorMessage::Single("Upstream request timed out".to_string()),
                error: "Gateway Timeout".to_string(),
                status_code: status.as_u16(),
            },
            Self::Database(_) | Self::Manifest(_) | Self::Internal(_) => NestErrorBody {
                message: NestErrorMessage::Single("Internal server error".to_string()),
                error: "Internal Server Error".to_string(),
                status_code: status.as_u16(),
            },
        }
    }
}
