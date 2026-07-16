//! The relay pipeline itself: producers, a pool of transform workers, and a
//! single aggregating sink, connected by tokio mpsc channels.
//!
//! ```text
//!   producers[P] ──▶ worker channels[W] ──▶ workers[W] ──▶ sink channel ──▶ sink
//! ```
//!
//! Producers shard messages across the worker channels round-robin. Each worker
//! parses and transforms its messages, folds them into the shared stats
//! registry, and forwards the result to the sink, which records per-message
//! pipeline latency.

use std::sync::Arc;
use std::time::Instant;

use anyhow::{anyhow, Result};
use tokio::sync::mpsc;

use crate::gen::{self, Rng};
use crate::parse::{self, Level};
use crate::stats::{LatencyHistogram, StatsRegistry};

const CHANNEL_DEPTH: usize = 8192;

pub struct RawMessage {
    pub seq: u64,
    pub producer: u32,
    pub created: Instant,
    pub payload: String,
}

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

#[derive(Clone, Copy)]
pub struct Config {
    pub messages: u64,
    pub producers: u32,
    pub workers: u32,
    pub seed: u64,
}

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

fn transform(msg: &RawMessage) -> Result<ParsedRecord> {
    let rec = parse::parse(&msg.payload)?;

    let mut tags = Vec::new();
    let mut summary = String::with_capacity(msg.payload.len() * 2);
    for field in msg.payload.split(';') {
        let trimmed = field.trim();
        tags.push(format!("[{}]", trimmed.to_lowercase()));
    }

    for tag in &tags {
        summary.push_str(tag);
        summary.push(' ');
    }
    let summary_trimmed = summary.trim_end();
    let summary = format!(
        "{}/{}/{} :: {}",
        rec.service,
        rec.level.as_str(),
        rec.code,
        summary_trimmed
    );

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

struct WorkerResult {
    registry: StatsRegistry,
    hist: LatencyHistogram,
    #[allow(dead_code)]
    checksum: u64,
}

fn worker_blocking(
    rx: &mut mpsc::Receiver<RawMessage>,
) -> Result<WorkerResult> {
    let mut registry = StatsRegistry::new();
    let mut hist = LatencyHistogram::new();
    let mut checksum: u64 = 0;
    while let Some(msg) = rx.blocking_recv() {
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
    Ok(WorkerResult { registry, hist, checksum })
}

pub async fn run(config: Config) -> Result<RunSummary> {
    let mut worker_txs = Vec::with_capacity(config.workers as usize);
    let mut worker_handles = Vec::with_capacity(config.workers as usize);
    for _ in 0..config.workers {
        let (tx, mut rx) = mpsc::channel::<RawMessage>(CHANNEL_DEPTH);
        worker_txs.push(tx);
        let handle = tokio::task::spawn_blocking(move || worker_blocking(&mut rx));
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

    let mut merged = StatsRegistry::new();
    let mut hist = LatencyHistogram::new();
    for handle in worker_handles {
        let result = handle.await??;
        merged.merge(&result.registry);
        hist.merge(&result.hist);
    }

    let elapsed = start.elapsed();
    tracing::debug!(recorded = hist.len(), "pipeline drained");

    let distinct_services = merged.distinct_services();
    let total = merged.total;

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
        p50_us: hist.percentile(50.0),
        p99_us: hist.percentile(99.0),
        distinct_services,
    })
}
