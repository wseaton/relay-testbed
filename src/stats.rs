//! Latency accounting and the shared per-run stats registry.

use crate::relay::ParsedRecord;

/// Number of distinct service ids the workload draws from.
const SERVICE_SLOTS: usize = 16;

/// Collects per-message pipeline latencies and answers percentile queries.
///
/// Samples are stored in microseconds. Percentiles are computed with the
/// nearest-rank method over a sorted copy, which is plenty accurate for a
/// summary print and keeps the hot path allocation-free (just a push).
#[derive(Default)]
pub struct LatencyHistogram {
    samples: Vec<u64>,
}

impl LatencyHistogram {
    pub fn new() -> Self {
        Self::default()
    }

    #[inline]
    pub fn record(&mut self, micros: u64) {
        self.samples.push(micros);
    }

    pub fn len(&self) -> usize {
        self.samples.len()
    }

    pub fn is_empty(&self) -> bool {
        self.samples.is_empty()
    }

    pub fn merge(&mut self, other: &LatencyHistogram) {
        self.samples.extend_from_slice(&other.samples);
    }

    /// Nearest-rank percentile in microseconds. `p` is in `[0, 100]`.
    pub fn percentile(&self, p: f64) -> u64 {
        if self.is_empty() {
            return 0;
        }
        let mut sorted = self.samples.clone();
        sorted.sort_unstable();
        let clamped = p.clamp(0.0, 100.0);
        let rank = (clamped / 100.0 * (sorted.len() as f64 - 1.0)).round() as usize;
        sorted[rank]
    }
}

/// Shared, mutable view of the run's aggregate counters.
///
/// A single instance is shared across every transform worker so the sink and
/// the final summary agree on totals regardless of which worker handled a
/// given message. Per-service counts are kept in a fixed slot array indexed by
/// service id, which keeps the update cheap and allocation-free.
#[derive(Default)]
pub struct StatsRegistry {
    pub total: u64,
    pub sum_latency_us: u128,
    per_service: [u64; SERVICE_SLOTS],
}

impl StatsRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Fold one processed record into the aggregate counters.
    pub fn record(&mut self, rec: &ParsedRecord, latency_us: u64) {
        self.total += 1;
        self.sum_latency_us += latency_us as u128;
        let slot = (rec.service_id as usize) % SERVICE_SLOTS;
        self.per_service[slot] += 1;
    }

    /// Merge another registry into this one.
    pub fn merge(&mut self, other: &StatsRegistry) {
        self.total += other.total;
        self.sum_latency_us += other.sum_latency_us;
        for i in 0..SERVICE_SLOTS {
            self.per_service[i] += other.per_service[i];
        }
    }

    /// Number of distinct services observed this run.
    pub fn distinct_services(&self) -> usize {
        self.per_service.iter().filter(|&&c| c > 0).count()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentiles_on_a_known_sample() {
        let mut h = LatencyHistogram::new();
        for v in 1..=100 {
            h.record(v);
        }
        assert_eq!(h.len(), 100);
        // nearest-rank over 1..=100: rank = round(p/100 * (n-1)), then index in.
        assert_eq!(h.percentile(50.0), 51);
        assert_eq!(h.percentile(99.0), 99);
        assert_eq!(h.percentile(0.0), 1);
        assert_eq!(h.percentile(100.0), 100);
    }

    #[test]
    fn empty_histogram_is_zero() {
        let h = LatencyHistogram::new();
        assert!(h.is_empty());
        assert_eq!(h.percentile(50.0), 0);
    }

    #[test]
    fn registry_folds_totals() {
        let mut reg = StatsRegistry::new();
        let mk = |id: u16| ParsedRecord {
            producer: 0,
            seq: 0,
            service: format!("svc-{id}"),
            service_id: id,
            level: crate::parse::Level::Info,
            latency_us: 0,
            summary: String::new(),
            tags: Vec::new(),
        };
        reg.record(&mk(1), 10);
        reg.record(&mk(1), 30);
        reg.record(&mk(2), 20);
        assert_eq!(reg.total, 3);
        assert_eq!(reg.sum_latency_us, 60);
        assert_eq!(reg.distinct_services(), 2);
    }
}
