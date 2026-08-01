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

    let fields: Vec<&str> = msg.payload.split(';').collect();
    let mut tags = Vec::with_capacity(fields.len());
    let mut summary = String::with_capacity(msg.payload.len() * 2);

    for field in &fields {
        let trimmed = field.trim();
        let lower = trimmed.to_lowercase();
        summary.push('[');
        summary.push_str(&lower);
        summary.push_str("] ");
        tags.push(format!("[{}]", lower));
    }

    let trimmed_summary = summary.trim_end();
    let full_summary = format!(
        "{}/{}/{} :: {}",
        rec.service,
        rec.level.as_str(),
        rec.code,
        trimmed_summary
    );

    let service_id = service_id_of(&rec.service);
    Ok(ParsedRecord {
        producer: msg.producer,
        seq: msg.seq,
        service_id,
        service: rec.service,
        level: rec.level,
        latency_us: msg.created.elapsed().as_micros() as u64,
        summary: full_summary,
        tags,
    })
}

async fn worker(
    mut rx: mpsc::Receiver<RawMessage>,
    sink_tx: mpsc::Sender<ParsedRecord>,
) -> Result<StatsRegistry> {
    let mut local_registry = StatsRegistry::new();
    while let Some(msg) = rx.recv().await {
        let record = transform(&msg)?;
        let latency = record.latency_us;
        local_registry.record(&record, latency);
        sink_tx
            .send(record)
            .await
            .map_err(|_| anyhow!("sink channel closed"))?;
    }
    Ok(local_registry)
}

/// The sink: record per-message latency and count what came through.
async fn sink(mut rx: mpsc::Receiver<ParsedRecord>) -> LatencyHistogram {
    let mut hist = LatencyHistogram::new();
    let mut checksum: u64 = 0;
    while let Some(rec) = rx.recv().await {
        hist.record(rec.latency_us);
        // Touch the derived fields so the transform work is observable and can
        // never be optimized away.
        checksum = checksum.wrapping_add(rec.tags.len() as u64);
        checksum = checksum.wrapping_add(rec.summary.len() as u64);
        checksum = checksum.wrapping_add(rec.seq);
        checksum = checksum.wrapping_add(rec.producer as u64);
        checksum = checksum.wrapping_add(rec.service_id as u64);
        checksum = checksum.wrapping_add(rec.service.len() as u64);
        checksum = checksum.wrapping_add(rec.level.as_str().len() as u64);
    }
    tracing::debug!(checksum, "sink drained");
    hist
}

pub async fn run(config: Config) -> Result<RunSummary> {
    let (sink_tx, sink_rx) = mpsc::channel::<ParsedRecord>(CHANNEL_DEPTH);

    let mut worker_txs = Vec::with_capacity(config.workers as usize);
    let mut worker_handles = Vec::with_capacity(config.workers as usize);
    for _ in 0..config.workers {
        let (tx, rx) = mpsc::channel::<RawMessage>(CHANNEL_DEPTH);
        worker_txs.push(tx);
        let handle = tokio::spawn(worker(rx, sink_tx.clone()));
        worker_handles.push(handle);
    }
    drop(sink_tx);
    let worker_txs = Arc::new(worker_txs);

    let sink_handle = tokio::spawn(sink(sink_rx));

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
    for handle in worker_handles {
        let local_reg = handle.await??;
        merged_registry.merge(&local_reg);
    }

    let hist = sink_handle.await?;
    let elapsed = start.elapsed();
    tracing::debug!(recorded = hist.len(), "pipeline drained");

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
        p50_us: hist.percentile(50.0),
        p99_us: hist.percentile(99.0),
        distinct_services,
    })
}
