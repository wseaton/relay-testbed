//! The relay pipeline itself: producers, a pool of transform workers, and a
//! single aggregating sink, connected by channels.
//!
//! ```text
//!   producers[P] ──▶ worker channels[W] ──▶ workers[W] (transform + sink)
//! ```
//!
//! Producers shard messages across the worker channels round-robin. Each worker
//! parses and transforms its messages, folds them into per-worker stats and
//! latency histograms, which are merged at the end.

use std::sync::Arc;
use std::time::Instant;

use anyhow::{anyhow, Result};
use tokio::sync::mpsc;

use crate::gen::{self, Rng};
use crate::parse::{self, Level};
use crate::stats::{LatencyHistogram, StatsRegistry};

/// Depth of each bounded channel.
const CHANNEL_DEPTH: usize = 8192;

/// A message as it enters the pipeline, stamped with the time it was created so
/// the sink can measure end-to-end pipeline latency.
pub struct RawMessage {
    pub seq: u64,
    pub producer: u32,
    pub created: Instant,
    pub payload: String,
}

/// The output of the transform stage: a normalized, tagged view of a log line.
pub struct ParsedRecord {
    pub producer: u32,
    pub seq: u64,
    pub service: String,
    pub service_id: u16,
    pub level: Level,
    pub latency_us: u64,
    pub summary: String,
    pub tags: Vec<String>,
}

/// Knobs for a single pipeline run.
#[derive(Clone, Copy)]
pub struct Config {
    pub messages: u64,
    pub producers: u32,
    pub workers: u32,
    pub seed: u64,
}

/// The numbers we print at the end of a run.
pub struct RunSummary {
    pub messages: u64,
    pub producers: u32,
    pub workers: u32,
    pub elapsed_ms: f64,
    pub throughput: f64,
    pub p50_us: u64,
    pub p99_us: u64,
    pub distinct_services: usize,
}

struct WorkerResult {
    registry: StatsRegistry,
    hist: LatencyHistogram,
}

/// One producer task: generate its slice of the workload and hand each message
/// to a worker, sharding round-robin across the worker channels.
async fn producer(
    id: u32,
    count: u64,
    base_seq: u64,
    worker_txs: Arc<Vec<mpsc::Sender<RawMessage>>>,
    seed: u64,
) -> Result<()> {
    let mut rng = Rng::new(seed ^ (id as u64).wrapping_mul(0x9E37_79B9));
    let n = worker_txs.len();
    for i in 0..count {
        let seq = base_seq + i;
        let payload = gen::message(&mut rng, seq);
        let msg = RawMessage {
            seq,
            producer: id,
            created: Instant::now(),
            payload,
        };
        let target = (i as usize) % n;
        worker_txs[target]
            .send(msg)
            .await
            .map_err(|_| anyhow!("worker channel closed"))?;
    }
    Ok(())
}

/// Extract the numeric id from a `svc-N` service name.
fn service_id_of(service: &str) -> u16 {
    service
        .rsplit('-')
        .next()
        .and_then(|n| n.parse().ok())
        .unwrap_or(0)
}

/// Normalize a raw message into a [`ParsedRecord`].
fn transform(msg: &RawMessage) -> Result<ParsedRecord> {
    let rec = parse::parse(&msg.payload)?;

    let mut tags = Vec::new();
    for field in msg.payload.split(';') {
        let mut tag = String::with_capacity(field.len() + 2);
        tag.push('[');
        for c in field.trim().chars() {
            for lc in c.to_lowercase() {
                tag.push(lc);
            }
        }
        tag.push(']');
        tags.push(tag);
    }

    let summary_prefix_len = rec.service.len() + 1 + rec.level.as_str().len() + 1 + 5 + 4;
    let tags_len: usize = tags.iter().map(|t| t.len() + 1).sum();
    let mut summary = String::with_capacity(summary_prefix_len + tags_len);
    summary.push_str(&rec.service);
    summary.push('/');
    summary.push_str(rec.level.as_str());
    summary.push('/');
    {
        use std::fmt::Write;
        let _ = write!(summary, "{}", rec.code);
    }
    summary.push_str(" :: ");
    for (i, tag) in tags.iter().enumerate() {
        if i > 0 {
            summary.push(' ');
        }
        summary.push_str(tag);
    }

    let service_id = service_id_of(&rec.service);
    Ok(ParsedRecord {
        producer: msg.producer,
        seq: msg.seq,
        service_id,
        service: rec.service,
        level: rec.level,
        latency_us: msg.created.elapsed().as_micros() as u64,
        summary,
        tags,
    })
}

/// One transform worker with integrated sink: pull messages, transform, record
/// stats and latency locally.
fn worker_thread(mut rx: mpsc::Receiver<RawMessage>) -> Result<WorkerResult> {
    let rt = tokio::runtime::Handle::current();
    let mut registry = StatsRegistry::new();
    let mut hist = LatencyHistogram::new();
    let mut checksum: u64 = 0;

    loop {
        let msg = match rt.block_on(rx.recv()) {
            Some(m) => m,
            None => break,
        };
        let record = transform(&msg)?;
        let latency = record.latency_us;

        registry.record(&record, latency);
        hist.record(latency);

        checksum = checksum.wrapping_add(record.tags.len() as u64);
        checksum = checksum.wrapping_add(record.summary.len() as u64);
        checksum = checksum.wrapping_add(record.seq);
        checksum = checksum.wrapping_add(record.producer as u64);
        checksum = checksum.wrapping_add(record.service_id as u64);
        checksum = checksum.wrapping_add(record.service.len() as u64);
        checksum = checksum.wrapping_add(record.level.as_str().len() as u64);
    }

    tracing::debug!(checksum, "worker drained");
    Ok(WorkerResult { registry, hist })
}

/// Run the whole pipeline to completion and return its summary.
pub async fn run(config: Config) -> Result<RunSummary> {
    let mut worker_txs = Vec::with_capacity(config.workers as usize);
    let mut worker_handles = Vec::with_capacity(config.workers as usize);
    for _ in 0..config.workers {
        let (tx, rx) = mpsc::channel::<RawMessage>(CHANNEL_DEPTH);
        worker_txs.push(tx);
        let handle = tokio::task::spawn_blocking(move || worker_thread(rx));
        worker_handles.push(handle);
    }
    let worker_txs = Arc::new(worker_txs);

    let start = Instant::now();

    let per_producer = config.messages / config.producers as u64;
    let remainder = config.messages % config.producers as u64;
    let mut producer_handles = Vec::with_capacity(config.producers as usize);
    let mut base_seq = 0u64;
    for id in 0..config.producers {
        let mut count = per_producer;
        if (id as u64) < remainder {
            count += 1;
        }
        let handle = tokio::spawn(producer(
            id,
            count,
            base_seq,
            Arc::clone(&worker_txs),
            config.seed,
        ));
        producer_handles.push(handle);
        base_seq += count;
    }

    for handle in producer_handles {
        handle.await??;
    }
    drop(worker_txs);

    let mut merged_registry = StatsRegistry::new();
    let mut merged_hist = LatencyHistogram::new();
    for handle in worker_handles {
        let result = handle.await??;
        merged_registry.merge(&result.registry);
        merged_hist.merge(&result.hist);
    }

    let elapsed = start.elapsed();
    tracing::debug!(recorded = merged_hist.len(), "pipeline drained");

    let distinct_services = merged_registry.distinct_services();
    let total = merged_registry.total;

    let elapsed_ms = elapsed.as_secs_f64() * 1000.0;
    let throughput = if elapsed.as_secs_f64() > 0.0 {
        total as f64 / elapsed.as_secs_f64()
    } else {
        0.0
    };

    Ok(RunSummary {
        messages: total,
        producers: config.producers,
        workers: config.workers,
        elapsed_ms,
        throughput,
        p50_us: merged_hist.percentile(50.0),
        p99_us: merged_hist.percentile(99.0),
        distinct_services,
    })
}
