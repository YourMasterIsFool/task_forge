use std::sync::Arc;
use std::time::Instant;

use axum::{
    Json, Router,
    extract::{State, rejection::JsonRejection},
    response::IntoResponse,
    routing::{get, post},
};
use axum_valid::{Valid, ValidRejection};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use validator::Validate;

use crate::{
    app_state::AppState,
    usecase::task_usecase::{TaskCreate, TaskStatus},
    utils::error::{AppError, AppErrorResponse},
};

pub struct TaskRouter {
    state: Arc<AppState>,
    route_name: String,
}

#[derive(Deserialize, Debug, Validate)]
pub struct TaskCreateDto {
    #[validate(required)]
    pub payload: Option<Value>,

    #[validate(required, length(min = 1))]
    pub registry_name: Option<String>,
    #[validate(required, length(min = 1))]
    pub webhook_url: Option<String>,
    #[validate(required)]
    pub status: Option<TaskStatus>,
}

impl From<TaskCreateDto> for TaskCreate {
    fn from(value: TaskCreateDto) -> Self {
        Self {
            payload: value.payload.unwrap_or_else(|| json!({})),
            registry_name: value.registry_name.unwrap_or_default(),
            status: value.status.unwrap_or_else(|| TaskStatus::Queue),
            webhook_url: value.webhook_url.unwrap_or_default(),
        }
    }
}
impl TaskRouter {
    pub fn new(state: Arc<AppState>) -> Self {
        Self {
            state: state,
            route_name: "task".into(),
        }
    }
    pub fn route(&self) -> Router {
        Router::new()
            .route(
                format!("/{}/create", &self.route_name).as_str(),
                post(Self::create_task),
            )
            .with_state(self.state.clone())
    }
    async fn create_task(
        State(state): State<Arc<AppState>>,
        payload: Result<Valid<Json<TaskCreateDto>>, ValidRejection<JsonRejection>>,
    ) -> Result<impl IntoResponse, AppError> {
        let started = Instant::now();
        let Valid(Json(payload)) = payload.map_err(AppError::from)?;
        let usecases = state.usecases.as_ref();

        let result = usecases
            .task
            .create_task(&payload.into())
            .await;

        let response = match result {
            Ok(created) => {
                state.metrics.observe("/task/create", "POST", "2xx", started);
                Ok(Json(json!({ "id": created })))
            }
            Err(err) => {
                state.metrics.observe("/task/create", "POST", "5xx", started);
                Err(AppError::InternalServerError(err.to_string()))
            }
        };

        response
    }
}
