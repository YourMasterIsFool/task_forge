use std::sync::Arc;

use crate::{
    config::database::Database, domain::repositories::task_repository::TaskRepository,
    infra::persistence::repositories::task_repo_impl::TaskRepoImpl,
};

pub struct Repositories {
    pub task: Arc<dyn TaskRepository>,
}

impl Repositories {
    pub fn new(database: Arc<Database>) -> Self {
        let task_impl = Arc::new(TaskRepoImpl::new(database.clone()));
        Self { task: task_impl }
    }
}
