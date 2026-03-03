use common::{CoordinatorResponse, TaskKind, WorkerRequest};
use std::collections::HashMap;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use uuid::Uuid;

pub fn hash_key(key: &str) -> usize {
    use std::hash::{DefaultHasher, Hash, Hasher};
    let mut h = DefaultHasher::new();
    key.hash(&mut h);
    h.finish() as usize
}

fn reduce_pairs<R>(all_pairs: Vec<(String, String)>, reduce_fn: &R) -> Vec<(String, String)>
where
    R: Fn(&str, Vec<String>) -> String,
{
    let mut sorted = all_pairs;
    sorted.sort_by(|a, b| a.0.cmp(&b.0));

    let mut output = Vec::new();
    let mut i = 0;
    while i < sorted.len() {
        let key = sorted[i].0.clone();
        let mut values = Vec::new();
        while i < sorted.len() && sorted[i].0 == key {
            values.push(sorted[i].1.clone());
            i += 1;
        }
        output.push((key.clone(), reduce_fn(&key, values)));
    }
    output
}

/// Connect to the crunch coordinator at `addr` and execute one MapReduce job.
/// `map_fn(filename, contents) -> [(key, value)]`
/// `reduce_fn(key, [values]) -> value`
///
/// The worker loops until the coordinator sends Shutdown.
/// 
/// For multiple rounds, chain runs in a similar way to what you would do inhadoop
/// toast::run("<addr>", map_fn1, reduce_fn1).await;
/// toast::run("<addr>", map_fn2, reduce_fn2).await;

pub async fn run<M, R>(addr: &str, map_fn: M, reduce_fn: R)
where
    M: Fn(&str, &str) -> Vec<(String, String)>,
    R: Fn(&str, Vec<String>) -> String,
{
    let worker_id = Uuid::new_v4();

    loop {
        let stream = TcpStream::connect(addr).await.unwrap();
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
                    TaskKind::Map { input_file, file_contents, n_reduce } => {
                        let pairs = map_fn(&input_file, &file_contents);
                        let mut data_by_bucket: HashMap<usize, Vec<(String, String)>> = HashMap::new();
                        for (k, v) in pairs {
                            let bucket = hash_key(&k) % n_reduce;
                            data_by_bucket.entry(bucket).or_default().push((k, v));
                        }
                        let report = WorkerRequest::ReportComplete { task_id: task.id, intermediate_data: data_by_bucket };
                        let mut msg = serde_json::to_string(&report).unwrap();
                        msg.push('\n');
                        writer.write_all(msg.as_bytes()).await.unwrap();
                    }
                    TaskKind::Reduce { bucket, intermediate_data } => {
                        let output_pairs = reduce_pairs(intermediate_data, &reduce_fn);
                        if !output_pairs.is_empty() {
                            let mut output = String::new();
                            for (k, v) in &output_pairs {
                                output.push_str(&format!("{} {}\n", k, v));
                            }
                            tokio::fs::write(format!("mr-out-{}", bucket), output).await.unwrap();
                        }
                        let report = WorkerRequest::ReportComplete { task_id: task.id, intermediate_data: HashMap::new() };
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
                println!("toast: shutting down");
                break;
            }
        }
    }
}
