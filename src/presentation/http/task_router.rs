use std::sync::Arc;
use std::time::Instant;

use axum::{
    Json, Router,
    extract::{Path, State, rejection::JsonRejection},
    response::IntoResponse,
    routing::{get, post, put},
};
use axum_valid::{Valid, ValidRejection};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use validator::Validate;

use crate::{
    app_state::AppState,
    application::usecases::task_usecase::{TaskCreateUsecaseType, UpdateTaskUsecaseType},
    domain::entities::task_entity::TaskStatus,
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

#[derive(Deserialize, Debug, Validate)]
pub struct UpdateTaskDto {
    #[validate(required)]
    pub payload: Option<Value>,

    #[validate(required, length(min = 1))]
    pub registry_name: Option<String>,
    #[validate(required, length(min = 1))]
    pub webhook_url: Option<String>,
    #[validate(required)]
    pub status: Option<TaskStatus>,
}

impl From<UpdateTaskDto> for UpdateTaskUsecaseType {
    fn from(value: UpdateTaskDto) -> Self {
        Self {
            payload: value.payload,
            registry_name: value.registry_name,
            status: value.status,
            webhook_url: value.webhook_url,
        }
    }
}
impl From<TaskCreateDto> for TaskCreateUsecaseType {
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
            state,
            route_name: "task".into(),
        }
    }
    pub fn route(&self) -> Router {
        Router::new()
            .route("/task/create", post(Self::create_task))
            .route("/task/create-db", post(Self::create_task_db_only))
            .route("/task/:id", get(Self::detail))
            .route("/task/update/:id", put(Self::update_task))
            .with_state(self.state.clone())
    }

    async fn detail(
        State(state): State<Arc<AppState>>,
        Path(id): Path<String>,
    ) -> Result<impl IntoResponse, AppError> {
        let started = Instant::now();

        let usecases = state.usecases.as_ref();

        match usecases.task.detail_task(id).await {
            Ok(task) => {
                state.metrics.observe("/task/:id", "GET", "2xx", started);
                Ok(Json(json!(task)))
            }
            Err(err) => {
                let status = match &err {
                    AppError::HttpException { code, .. } if (400..500).contains(code) => "4xx",
                    _ => "5xx",
                };
                state.metrics.observe("/task/:id", "GET", status, started);
                Err(err)
            }
        }
    }

    async fn update_task(
        State(state): State<Arc<AppState>>,
        Path(id): Path<String>,
        payload: Result<Valid<Json<UpdateTaskDto>>, ValidRejection<JsonRejection>>,
    ) -> Result<impl IntoResponse, AppError> {
        let started = Instant::now();
        let Valid(Json(payload)) = payload.map_err(AppError::from)?;
        let usecases = state.usecases.as_ref();

        let result = usecases
            .task
            .update_task(id, payload.into())
            .await
            .map_err(|err| {
                state
                    .metrics
                    .observe("/task/update/:id", "PUT", "5xx", started);

                err
            })?;
        Ok(Json(json!({
            "id": result
        })))
    }
    async fn create_task(
        State(state): State<Arc<AppState>>,
        payload: Result<Valid<Json<TaskCreateDto>>, ValidRejection<JsonRejection>>,
    ) -> Result<impl IntoResponse, AppError> {
        let started = Instant::now();
        let Valid(Json(payload)) = payload.map_err(AppError::from)?;
        let usecases = state.usecases.as_ref();

        let result = usecases.task.create_task(payload.into()).await;

        let response = match result {
            Ok(created) => {
                state
                    .metrics
                    .observe("/task/create", "POST", "2xx", started);
                Ok(Json(json!({ "id": created })))
            }
            Err(err) => {
                let status = match &err {
                    AppError::HttpException { code, .. } if (400..500).contains(code) => "4xx",
                    _ => "5xx",
                };
                state
                    .metrics
                    .observe("/task/create", "POST", status, started);
                Err(err)
            }
        };

        response
    }

    async fn create_task_db_only(
        State(state): State<Arc<AppState>>,
        payload: Result<Valid<Json<TaskCreateDto>>, ValidRejection<JsonRejection>>,
    ) -> Result<impl IntoResponse, AppError> {
        let started = Instant::now();
        let Valid(Json(payload)) = payload.map_err(AppError::from)?;

        let result = state
            .usecases
            .task
            .create_task_db_only(payload.into())
            .await;

        match result {
            Ok(id) => {
                state
                    .metrics
                    .observe("/task/create-db", "POST", "2xx", started);
                Ok(Json(json!({ "id": id })))
            }
            Err(err) => {
                state
                    .metrics
                    .observe("/task/create-db", "POST", "5xx", started);
                Err(err)
            }
        }
    }
}
