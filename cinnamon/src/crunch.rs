use common::{CoordinatorResponse, TaskKind, WorkerRequest};
use std::collections::HashMap;
use std::io::Write;
use std::process::{Command, Stdio};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use uuid::Uuid;

fn hash_key(key: &str) -> usize {
    use std::hash::{DefaultHasher, Hash, Hasher};
    let mut h = DefaultHasher::new();
    key.hash(&mut h);
    h.finish() as usize
}

fn reduce_pairs(
    intermediate_data: Vec<(String, String)>,
    reducer: &str,
    output_dir: &str,
    bucket: usize,
) {
    let mut sorted = intermediate_data;
    sorted.sort_by(|a, b| a.0.cmp(&b.0));

    let mut i = 0;
    while i < sorted.len() {
        let key = sorted[i].0.clone();
        let mut values = Vec::new();
        while i < sorted.len() && sorted[i].0 == key {
            values.push(sorted[i].1.clone());
            i += 1;
        }

        let mut child = Command::new(reducer)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .expect("failed to spawn reducer");

        if let Some(ref mut stdin) = child.stdin {
            stdin.write_all(format!("{}\n", key).as_bytes()).ok();
            for v in &values {
                stdin.write_all(format!("{}\n", v).as_bytes()).ok();
            }
        }

        let output = child.wait_with_output().expect("reducer failed");
        let result = String::from_utf8_lossy(&output.stdout).trim().to_string();

        std::fs::create_dir_all(output_dir).ok();
        let path = format!("{}/mr-out-{}", output_dir, bucket);
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .unwrap();
        writeln!(file, "{} {}", key, result).ok();
    }
}

fn run_mapper(mapper: &str, file_contents: &str, n_reduce: usize) -> HashMap<usize, Vec<(String, String)>> {
    let mut child = Command::new(mapper)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .expect("failed to spawn mapper");

    if let Some(ref mut stdin) = child.stdin {
        stdin.write_all(file_contents.as_bytes()).ok();
    }

    let output = child.wait_with_output().expect("mapper failed");
    let stdout = String::from_utf8_lossy(&output.stdout);

    let mut data_by_bucket: HashMap<usize, Vec<(String, String)>> = HashMap::new();
    for line in stdout.lines() {
        if let Some((key, value)) = line.split_once('\t') {
            let bucket = hash_key(key) % n_reduce;
            data_by_bucket
                .entry(bucket)
                .or_default()
                .push((key.to_string(), value.to_string()));
        }
    }
    data_by_bucket
}

pub async fn run(addr: String) {
    let worker_id = Uuid::new_v4();
    println!("worker {} connecting to {}", worker_id, addr);

    loop {
        let stream = TcpStream::connect(&addr).await.unwrap();
        let (reader, mut writer) = stream.into_split();
        let mut reader = BufReader::new(reader);

        let req = WorkerRequest::RequestTask { worker_id };
        let mut msg = serde_json::to_string(&req).unwrap();
        msg.push('\n');
        writer.write_all(msg.as_bytes()).await.unwrap();

        let mut line = String::new();
        reader.read_line(&mut line).await.unwrap();
        let resp: CoordinatorResponse = serde_json::from_str(&line).unwrap();

        match resp {
            CoordinatorResponse::Task(task) => {
                match task.kind {
                    TaskKind::Map {
                        input_file: _,
                        file_contents,
                        n_reduce,
                        mapper,
                    } => {
                        let data_by_bucket = run_mapper(&mapper, &file_contents, n_reduce);
                        let report = WorkerRequest::ReportComplete {
                            task_id: task.id,
                            intermediate_data: data_by_bucket,
                        };
                        let mut msg = serde_json::to_string(&report).unwrap();
                        msg.push('\n');
                        writer.write_all(msg.as_bytes()).await.unwrap();
                    }
                    TaskKind::Reduce {
                        bucket,
                        intermediate_data,
                        output_dir,
                        reducer,
                    } => {
                        reduce_pairs(intermediate_data, &reducer, &output_dir, bucket);
                        let report = WorkerRequest::ReportComplete {
                            task_id: task.id,
                            intermediate_data: HashMap::new(),
                        };
                        let mut msg = serde_json::to_string(&report).unwrap();
                        msg.push('\n');
                        writer.write_all(msg.as_bytes()).await.unwrap();
                    }
                }
            }
            CoordinatorResponse::Wait => {
                tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;
            }
            CoordinatorResponse::Shutdown => {
                println!("worker: coordinator finished, shutting down");
                break;
            }
        }
    }
}
