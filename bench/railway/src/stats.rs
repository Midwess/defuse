//! Latency histograms that merge exactly across clients and runners: 8 buckets per
//! power of two of microseconds, so a percentile is within about 9 % of the true value.

use serde_json::{Value, json};
use std::{collections::BTreeMap, time::Duration};

const BUCKETS: usize = 8 * 36;

#[derive(Clone)]
pub struct Histogram {
    buckets: Vec<u64>,
    count: u64,
    sum_us: u64,
    max_us: u64,
}

impl Default for Histogram {
    fn default() -> Self {
        Self {
            buckets: vec![0; BUCKETS],
            count: 0,
            sum_us: 0,
            max_us: 0,
        }
    }
}

impl Histogram {
    pub fn record(&mut self, elapsed: Duration) {
        let us = elapsed.as_micros().max(1) as u64;
        let index = ((us as f64).log2() * 8.0) as usize;
        self.buckets[index.min(BUCKETS - 1)] += 1;
        self.count += 1;
        self.sum_us += us;
        self.max_us = self.max_us.max(us);
    }

    pub fn merge(&mut self, other: &Self) {
        for (a, b) in self.buckets.iter_mut().zip(&other.buckets) {
            *a += b;
        }
        self.count += other.count;
        self.sum_us += other.sum_us;
        self.max_us = self.max_us.max(other.max_us);
    }

    pub fn to_json(&self) -> Value {
        // Sparse: only the buckets that hold samples.
        let buckets: BTreeMap<String, u64> = self
            .buckets
            .iter()
            .enumerate()
            .filter(|(_, n)| **n > 0)
            .map(|(i, n)| (i.to_string(), *n))
            .collect();
        json!({"count": self.count, "sum_us": self.sum_us, "max_us": self.max_us, "buckets": buckets})
    }
}

/// Every operation of one client or one runner: a histogram per operation and error
/// counts per operation and message.
#[derive(Default, Clone)]
pub struct Stats {
    pub ops: BTreeMap<String, Histogram>,
    pub errors: BTreeMap<String, u64>,
}

impl Stats {
    pub fn record(&mut self, op: &str, elapsed: Duration) {
        self.ops.entry(op.to_owned()).or_default().record(elapsed);
    }

    pub fn error(&mut self, op: &str, error: impl std::fmt::Display) {
        let mut message = error.to_string();
        message.truncate(120);
        *self.errors.entry(format!("{op}: {message}")).or_default() += 1;
    }

    pub fn merge(&mut self, other: &Self) {
        for (op, histogram) in &other.ops {
            self.ops.entry(op.clone()).or_default().merge(histogram);
        }
        for (error, count) in &other.errors {
            *self.errors.entry(error.clone()).or_default() += count;
        }
    }

    pub fn to_json(&self) -> Value {
        json!({
            "ops": self.ops.iter().map(|(op, h)| (op.clone(), h.to_json())).collect::<BTreeMap<_, _>>(),
            "errors": self.errors,
        })
    }
}
