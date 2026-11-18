use std::sync::Arc;

use crate::usecase::usecases::Usecases;
use crate::metrics::AppMetrics;

#[derive(Clone)]
pub struct AppState {
    pub usecases: Arc<Usecases>,
    pub metrics: Arc<AppMetrics>,
}
