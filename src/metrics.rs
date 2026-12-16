//! Minimal Prometheus exposition, hand-rolled (no registry/client deps).
//! Counters are keyed by (endpoint_id, status); durations are a classic
//! histogram with fixed buckets.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

const BUCKETS: [f64; 7] = [0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0];

#[derive(Debug, Default)]
struct Inner {
    counters: HashMap<(String, String), u64>,
    bucket_counts: [u64; BUCKETS.len()],
    duration_sum: f64,
    duration_count: u64,
}

#[derive(Debug, Default)]
pub struct Metrics {
    inner: Mutex<Inner>,
}

impl Metrics {
    pub fn new() -> Self {
        Self::default()
    }

    /// status: "delivered" | "failed" | "dlq"
    pub fn inc(&self, endpoint_id: &str, status: &str) {
        let mut g = self.inner.lock().unwrap();
        *g.counters
            .entry((endpoint_id.to_string(), status.to_string()))
            .or_insert(0) += 1;
    }

    pub fn observe_duration(&self, d: Duration) {
        let secs = d.as_secs_f64();
        let mut g = self.inner.lock().unwrap();
        g.duration_sum += secs;
        g.duration_count += 1;
        for (i, &le) in BUCKETS.iter().enumerate() {
            if secs <= le {
                g.bucket_counts[i] += 1;
                break;
            }
        }
    }

    pub fn render(&self) -> String {
        let g = self.inner.lock().unwrap();
        let mut out = String::new();
        out.push_str("# HELP webhook_delivery_total Deliveries by endpoint and outcome\n");
        out.push_str("# TYPE webhook_delivery_total counter\n");
        let mut keys: Vec<_> = g.counters.keys().collect();
        keys.sort();
        for (endpoint_id, status) in keys {
            out.push_str(&format!(
                "webhook_delivery_total{{endpoint_id=\"{endpoint_id}\",status=\"{status}\"}} {}\n",
                g.counters[&(endpoint_id.clone(), status.clone())]
            ));
        }
        out.push_str("# HELP webhook_delivery_duration_seconds Duration of delivery HTTP calls\n");
        out.push_str("# TYPE webhook_delivery_duration_seconds histogram\n");
        let mut cumulative = 0u64;
        for (i, &le) in BUCKETS.iter().enumerate() {
            cumulative += g.bucket_counts[i];
            out.push_str(&format!(
                "webhook_delivery_duration_seconds_bucket{{le=\"{le}\"}} {cumulative}\n"
            ));
        }
        out.push_str(&format!(
            "webhook_delivery_duration_seconds_bucket{{le=\"+Inf\"}} {}\n",
            g.duration_count
        ));
        out.push_str(&format!(
            "webhook_delivery_duration_seconds_sum {}\n",
            g.duration_sum
        ));
        out.push_str(&format!(
            "webhook_delivery_duration_seconds_count {}\n",
            g.duration_count
        ));
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn render_prometheus_text() {
        let m = Metrics::new();
        m.inc("ep-1", "delivered");
        m.inc("ep-1", "delivered");
        m.inc("ep-1", "failed");
        m.observe_duration(Duration::from_millis(3));
        m.observe_duration(Duration::from_secs(20));
        let txt = m.render();
        assert!(txt.contains("webhook_delivery_total{endpoint_id=\"ep-1\",status=\"delivered\"} 2"));
        assert!(txt.contains("webhook_delivery_total{endpoint_id=\"ep-1\",status=\"failed\"} 1"));
        assert!(txt.contains("webhook_delivery_duration_seconds_bucket{le=\"0.01\"} 1"));
        assert!(txt.contains("webhook_delivery_duration_seconds_bucket{le=\"+Inf\"} 2"));
        assert!(txt.contains("webhook_delivery_duration_seconds_count 2"));
    }
}
