use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use uuid::Uuid;

/// Tasks sent from crunch to toast workers
#[derive(Serialize, Deserialize, Clone)]
pub enum TaskKind {
    Map {
        input_file: String,
        file_contents: String,
        n_reduce: usize,
        mapper: String,
    },
    Reduce {
        bucket: usize,
        intermediate_data: Vec<(String, String)>,
        output_dir: String,
        reducer: String,
    },
}

#[derive(Serialize, Deserialize, Clone, PartialEq)]
pub enum TaskStatus {
    Idle,
    InProgress,
    Completed,
}

#[derive(Serialize, Deserialize, Clone)]
pub struct Task {
    pub id: Uuid,
    pub kind: TaskKind,
    pub status: TaskStatus,
}

/// Messages from toast workers to crunch
#[derive(Serialize, Deserialize)]
pub enum WorkerRequest {
    RequestTask {
        worker_id: Uuid,
    },
    ReportComplete {
        task_id: Uuid,
        intermediate_data: HashMap<usize, Vec<(String, String)>>,
    },
    ReportFailed {
        task_id: Uuid,
    },
}

/// Messages from crunch to toast workers
#[derive(Serialize, Deserialize)]
pub enum CoordinatorResponse {
    Task(Task),
    Wait,
    Shutdown,
}
