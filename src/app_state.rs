use std::sync::Arc;

use crate::{application::usecases::usecases::Usecases, metrics::AppMetrics};

#[derive(Clone)]
pub struct AppState {
    pub usecases: Arc<Usecases>,
    pub metrics: Arc<AppMetrics>,
}
