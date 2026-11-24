use serde::{Deserialize, Serialize};

#[derive(Deserialize, Serialize, Clone, Debug)]
pub enum TaskStatus {
    Queue,
    Success,
    Failed,
    Dlq,
}

impl TaskStatus {
    pub fn to_string(&self) -> String {
        match self {
            TaskStatus::Success => "SUCCESS".into(),
            TaskStatus::Queue => "QUEUE".into(),
            TaskStatus::Failed => "FAILED".into(),
            TaskStatus::Dlq => "DLQ".into(),
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error("invalid task status: {0}")]
pub struct TaskStatusError(String);

impl TryFrom<String> for TaskStatus {
    type Error = TaskStatusError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        match value.as_str() {
            "QUEUE" => Ok(Self::Queue),
            "SUCCESS" => Ok(Self::Success),
            "FAILED" => Ok(Self::Failed),
            "DLQ" => Ok(Self::Dlq),
            _ => Err(TaskStatusError(value)),
        }
    }
}
#[derive(Debug, Serialize, Clone)]
pub struct TaskEntity {
    pub registry_name: String,
    pub id: String,
    pub webhook_url: String,
    pub status: TaskStatus,
    pub created_at: String,
}

impl TaskEntity {
    pub fn change_status(&mut self, status: TaskStatus) {
        self.status = status;
    }
}
#[derive(Deserialize, Debug, Clone)]
pub struct TaskCreateEntity {
    pub payload: serde_json::Value,
    pub registry_name: String,
    pub webhook_url: String,
    pub status: TaskStatus,
}
