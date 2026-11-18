use std::collections::HashMap;

use axum::{
    Json,
    body::Body,
    extract::rejection::JsonRejection,
    http::{Response, StatusCode, status},
    response::IntoResponse,
};
use axum_valid::{ValidRejection, ValidationRejection};
use lapin::message;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use thiserror::Error;
use validator::{ValidateContains, ValidationError, ValidationErrors};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ErrorMeta {
    pub success: bool,
    pub code: u16,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ErrorDetail {
    pub message: String,
    pub exception: String,
    pub errors: Option<serde_json::Map<String, serde_json::Value>>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct AppErrorResponse {
    pub meta: ErrorMeta,
    pub details: ErrorDetail,
}

#[derive(Debug, Error)]
pub enum AppError {
    #[error("Internal Server Error: {0}")]
    InternalServerError(String),

    #[error("Error:{exception:?} message: {message:?}")]
    HttpException {
        exception: String,
        message: String,
        code: u16,
    },

    // for invalid json
    #[error("Invalid Json")]
    InvalidJson(JsonRejection),
    // for validation error
    #[error("Validation error")]
    ValidationError(ValidationErrors),
}

impl From<ValidRejection<JsonRejection>> for AppError {
    fn from(value: ValidRejection<JsonRejection>) -> Self {
        match value {
            ValidRejection::Valid(error) => Self::ValidationError(error),
            ValidationRejection::Inner(error) => Self::InvalidJson(error),
        }
    }
}

impl IntoResponse for AppError {
    fn into_response(self) -> axum::response::Response {
        let (message, exception, code, details): (
            String,
            String,
            StatusCode,
            Option<Map<String, Value>>,
        ) = match self {
            AppError::InternalServerError(err) => (
                err,
                "INTERNAL_SERVER_ERROR".into(),
                StatusCode::INTERNAL_SERVER_ERROR,
                None,
            ),

            AppError::HttpException {
                exception,
                message,
                code,
            } => (
                message,
                exception,
                StatusCode::from_u16(code).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
                None,
            ),

            AppError::InvalidJson(err) => {
                let mut details = Map::new();
                details.insert("body".into(), json!([err.body_text()]));

                (
                    "Invalid request body".into(),
                    "INVALID_JSON".into(),
                    StatusCode::BAD_REQUEST,
                    Some(details),
                )
            }

            AppError::ValidationError(err) => {
                let validation_errors = err
                    .field_errors()
                    .into_iter()
                    .map(|(field, errors)| {
                        let messages = errors
                            .iter()
                            .next()
                            .map(|error| {
                                let mut messages = vec![json!(error.code.to_string())];

                                if let Some(message) = error.message.as_ref() {
                                    let message = message.to_string();
                                    if !message.is_empty() {
                                        messages.push(json!(message));
                                    }
                                }

                                json!(messages)
                            })
                            .unwrap_or_else(|| json!([]));

                        (field.to_string(), json!(messages))
                    })
                    .collect();

                (
                    "Error validation".into(),
                    "INVALID_PAYLOAD".into(),
                    StatusCode::NOT_FOUND,
                    Some(validation_errors),
                )
            }
        };

        let body = AppErrorResponse {
            meta: ErrorMeta {
                success: false,
                code: code.as_u16(),
            },
            details: ErrorDetail {
                message,
                exception,
                errors: details,
            },
        };

        (code, Json(body)).into_response()
    }
}
