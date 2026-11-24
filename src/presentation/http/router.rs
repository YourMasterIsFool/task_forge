use std::sync::Arc;

use axum::{Router, response::IntoResponse, routing::get};

use crate::{app_state::AppState, presentation::http::task_router::TaskRouter};

pub struct MainRouter {
    app_state: Arc<AppState>,
}

impl MainRouter {
    pub fn new(state: Arc<AppState>) -> Self {
        Self { app_state: state }
    }

    pub fn init_router(&self) -> Router {
        let task_router = TaskRouter::new(self.app_state.clone());
        let state = self.app_state.clone();
        Router::new()
            .route("/health", get(|| async { "ok" }))
            .route(
                "/metrics",
                get(move || async move { state.metrics.response().into_response() }),
            )
            .merge(task_router.route())
    }
}
