//! Prometheus metrics, named as in the Java bridge where the same quantity exists.
//!
//! Paths are reported as route templates: the Java bridge uses the raw path, which creates one series per consumer.

use crate::kafka_metrics::{self, Naming};
use prometheus::{
    Encoder, HistogramOpts, HistogramVec, IntCounter, IntCounterVec, IntGauge, IntGaugeVec, Opts, Registry, TextEncoder,
};

pub struct Metrics {
    registry: Registry,
    pub connections: IntGauge,
    pub active_requests: IntGaugeVec,
    requests: IntCounterVec,
    response_time: HistogramVec,
    request_bytes: IntCounterVec,
    response_bytes: IntCounterVec,
    pub rejected: IntCounter,
    pub consumers: IntGauge,
    /// How the metrics of the Kafka clients are named.
    kafka: Naming,
}

impl Metrics {
    pub fn new(kafka: Naming) -> Result<Self, prometheus::Error> {
        let registry = Registry::new();
        let counter = |name: &str, help: &str, labels: &[&str]| {
            let c = IntCounterVec::new(Opts::new(name, help), labels)?;
            registry.register(Box::new(c.clone()))?;
            Ok::<_, prometheus::Error>(c)
        };
        let gauge = |name: &str, help: &str| {
            let g = IntGauge::new(name, help)?;
            registry.register(Box::new(g.clone()))?;
            Ok::<_, prometheus::Error>(g)
        };
        let http = "strimzi_bridge_http_server";
        let active_requests = IntGaugeVec::new(
            Opts::new(format!("{http}_active_requests"), "Number of requests being processed"),
            &["method", "path"],
        )?;
        registry.register(Box::new(active_requests.clone()))?;
        let response_time = HistogramVec::new(
            HistogramOpts::new(format!("{http}_response_time_seconds"), "Request processing time").buckets(vec![
                0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 60.0,
            ]),
            &["code", "method", "path"],
        )?;
        registry.register(Box::new(response_time.clone()))?;
        let rejected =
            IntCounter::new("executor_rejected_tasks_total", "Requests rejected because the bridge is overloaded")?;
        registry.register(Box::new(rejected.clone()))?;
        #[cfg(target_os = "linux")]
        registry.register(Box::new(prometheus::process_collector::ProcessCollector::for_self()))?;
        Ok(Metrics {
            connections: gauge(&format!("{http}_active_connections"), "Number of opened connections to the server")?,
            consumers: gauge("strimzi_bridge_consumers", "Number of consumer instances")?,
            requests: counter(
                &format!("{http}_requests_total"),
                "Number of processed requests",
                &["code", "method", "path"],
            )?,
            request_bytes: counter(
                &format!("{http}_request_bytes_sum"),
                "Size of requests in bytes",
                &["method", "path"],
            )?,
            response_bytes: counter(
                &format!("{http}_response_bytes_sum"),
                "Size of responses in bytes",
                &["code", "method", "path"],
            )?,
            kafka,
            registry,
            active_requests,
            response_time,
            rejected,
        })
    }

    pub fn request_done(&self, method: &str, path: &str, code: u16, seconds: f64, read: usize, written: u64) {
        let code = code.to_string();
        self.requests.with_label_values(&[code.as_str(), method, path]).inc();
        self.response_time.with_label_values(&[code.as_str(), method, path]).observe(seconds);
        self.request_bytes.with_label_values(&[method, path]).inc_by(read as u64);
        self.response_bytes.with_label_values(&[code.as_str(), method, path]).inc_by(written);
    }

    pub fn scrape(&self) -> Vec<u8> {
        let mut out = Vec::new();
        if let Err(e) = TextEncoder::new().encode(&self.registry.gather(), &mut out) {
            tracing::error!("Cannot encode metrics: {e}");
        }
        out.extend(kafka_metrics::render(&self.kafka).bytes());
        // The process collector counts whole seconds only. This one has the name and precision of the Java bridge.
        #[cfg(target_os = "linux")]
        {
            let cpu = rustix::time::clock_gettime(rustix::time::ClockId::ProcessCPUTime);
            let ns = i128::from(cpu.tv_sec) * 1_000_000_000 + i128::from(cpu.tv_nsec);
            let name = "process_cpu_time_ns_total";
            out.extend(
                format!("# HELP {name} CPU time used by the process\n# TYPE {name} counter\n{name} {ns}\n").bytes(),
            );
        }
        out
    }
}
