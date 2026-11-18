use std::sync::Arc;

use serde::Serialize;

use crate::{
    config::database::Database,
    core::publisher::{self, Publisher},
    usecase::task_usecase::TaskUsecase,
};

#[derive(Clone)]
pub struct Usecases {
    pub task: Arc<TaskUsecase>,
    pub publisher: Arc<dyn Publisher + Send + Sync + 'static>,
}

impl Usecases {
    pub fn new(database: Arc<Database>, publisher: Arc<dyn Publisher>) -> Self {
        let task = Arc::new(TaskUsecase::new(database.clone(), publisher.clone()));

        Self { task, publisher }
    }
}
