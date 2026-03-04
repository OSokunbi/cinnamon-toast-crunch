use argh::FromArgs;
use common::{CoordinatorResponse, Task, TaskKind, TaskStatus, WorkerRequest};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use uuid::Uuid;

#[derive(PartialEq, Eq)]
enum Phase { Map, Reduce, Done }

struct Coordinator {
    tasks: Vec<Task>,
    started_at: HashMap<Uuid, Instant>,
    intermediate_data: HashMap<usize, Vec<(String, String)>>,
    n_reduce: usize,
    phase: Phase,
    task_timeout: Duration,
}

impl Coordinator {
    pub fn new(input_files: Vec<(String, String)>, n_reduce: usize, timeout: u64) -> Self {
        let tasks = input_files
            .into_iter()
            .map(|(input_file, file_contents)| Task {
                id: Uuid::new_v4(),
                kind: TaskKind::Map { input_file, file_contents, n_reduce },
                status: TaskStatus::Idle,
            })
            .collect();
        Self {
            tasks,
            started_at: HashMap::new(),
            intermediate_data: HashMap::new(),
            n_reduce,
            phase: Phase::Map,
            task_timeout: Duration::from_secs(timeout),
        }
    }

    pub fn assign_task(&mut self) -> CoordinatorResponse {
        if self.phase == Phase::Done {
            return CoordinatorResponse::Shutdown;
        }
        if let Some(task) = self.tasks.iter_mut().find(|t| t.status == TaskStatus::Idle) {
            task.status = TaskStatus::InProgress;
            self.started_at.insert(task.id, Instant::now());
            CoordinatorResponse::Task(task.clone())
        } else {
            CoordinatorResponse::Wait
        }
    }

    pub fn complete_task(&mut self, task_id: Uuid, data_by_bucket: HashMap<usize, Vec<(String, String)>>) {
        self.started_at.remove(&task_id);
        if let Some(task) = self.tasks.iter_mut().find(|t| t.id == task_id) {
            task.status = TaskStatus::Completed;
            if matches!(task.kind, TaskKind::Map { .. }) {
                for (bucket, pairs) in data_by_bucket {
                    self.intermediate_data.entry(bucket).or_default().extend(pairs);
                }
            }
        }
        self.advance_phase();
    }

    pub fn fail_task(&mut self, task_id: Uuid) {
        self.started_at.remove(&task_id);
        if let Some(task) = self.tasks.iter_mut().find(|t| t.id == task_id) {
            task.status = TaskStatus::Idle;
        }
    }

    pub fn reap_timed_out_tasks(&mut self) {
        let now = Instant::now();
        let timed_out: Vec<Uuid> = self.started_at
            .iter()
            .filter(|(_, started)| now.duration_since(**started) > self.task_timeout)
            .map(|(id, _)| *id)
            .collect();
        for id in timed_out {
            println!("task {} timed out — reassigning", id);
            self.started_at.remove(&id);
            if let Some(task) = self.tasks.iter_mut().find(|t| t.id == id) {
                task.status = TaskStatus::Idle;
            }
        }
    }

    pub fn advance_phase(&mut self) {
        if self.phase == Phase::Map
            && self.tasks.iter().all(|t| t.status == TaskStatus::Completed)
        {
            self.phase = Phase::Reduce;
            self.tasks = (0..self.n_reduce)
                .filter_map(|bucket| {
                    let data = self.intermediate_data.remove(&bucket).unwrap_or_default();
                    if data.is_empty() { return None; }
                    Some(Task {
                        id: Uuid::new_v4(),
                        kind: TaskKind::Reduce { bucket, intermediate_data: data },
                        status: TaskStatus::Idle,
                    })
                })
                .collect();

            if self.tasks.is_empty() {
                self.phase = Phase::Done;
            }
        } else if self.phase == Phase::Reduce
            && self.tasks.iter().all(|t| t.status == TaskStatus::Completed)
        {
            self.phase = Phase::Done;
        }
    }
}

async fn handle_conn(stream: TcpStream, coordinator: Arc<Mutex<Coordinator>>) {
    let (reader, mut writer) = stream.into_split();
    let mut reader = BufReader::new(reader);

    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).await.unwrap() == 0 {
            return;
        }

        let req: WorkerRequest = serde_json::from_str(&line).unwrap();
        let resp = {
            let mut coord = coordinator.lock().unwrap();
            match req {
                WorkerRequest::RequestTask { .. } => coord.assign_task(),
                WorkerRequest::ReportComplete { task_id, intermediate_data } => {
                    coord.complete_task(task_id, intermediate_data);
                    CoordinatorResponse::Wait
                }
                WorkerRequest::ReportFailed { task_id } => {
                    coord.fail_task(task_id);
                    CoordinatorResponse::Wait
                }
            }
        };

        let mut resp_str = serde_json::to_string(&resp).unwrap();
        resp_str.push('\n');
        writer.write_all(resp_str.as_bytes()).await.unwrap();
    }
}

/// cinnamon coordinator — assigns map/reduce tasks to workers
#[derive(FromArgs)]
struct Args {
    /// address to listen on (e.g. 0.0.0.0:7878)
    #[argh(option)]
    addr: String,
    /// number of reduce buckets
    #[argh(option)]
    n_reduce: usize,
    /// task timeout in seconds
    #[argh(option)]
    timeout: u64,
    /// input files to process
    #[argh(positional)]
    files: Vec<String>,
}

#[tokio::main]
async fn main() {
    let args: Args = argh::from_env();

    let mut input_files = Vec::new();
    for path in &args.files {
        let contents = tokio::fs::read_to_string(path)
            .await
            .unwrap_or_else(|_| panic!("could not read file: {}", path));
        input_files.push((path.clone(), contents));
    }

    let coordinator = Arc::new(Mutex::new(Coordinator::new(input_files, args.n_reduce, args.timeout)));

    let coordinator_timeout = Arc::clone(&coordinator);
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(5)).await;
            coordinator_timeout.lock().unwrap().reap_timed_out_tasks();
        }
    });

    let listener = TcpListener::bind(&args.addr).await.unwrap();
    println!("crunch listening on {} (n_reduce={})", &args.addr, args.n_reduce);

    loop {
        let (stream, _addr) = listener.accept().await.unwrap();
        let coordinator = Arc::clone(&coordinator);
        tokio::spawn(async move {
            handle_conn(stream, coordinator).await;
        });
    }
}
