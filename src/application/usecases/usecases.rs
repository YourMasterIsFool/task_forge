use std::sync::Arc;

use serde::Serialize;

use crate::{
    application::usecases::task_usecase::TaskUsecase,
    config::database::Database,
    core::publisher::{self, Publisher},
    repositories::Repositories,
};

#[derive(Clone)]
pub struct Usecases {
    pub task: Arc<TaskUsecase>,
}

impl Usecases {
    pub fn new(
        database: Arc<Database>,
        publisher: Arc<dyn Publisher>,
        repo: Arc<Repositories>,
    ) -> Self {
        let task = Arc::new(TaskUsecase::new(
            database.clone(),
            publisher.clone(),
            repo.task.clone(),
        ));

        Self { task }
    }
}
