use std::net::SocketAddr;

use prometheus::{
    Encoder, HistogramOpts, HistogramVec, IntCounterVec, Opts, Registry, TextEncoder,
};
use tokio::io::AsyncWriteExt;
use tokio_util::sync::CancellationToken;
use tracing::info;

#[derive(Clone)]
pub struct Metrics {
    pub request_duration: HistogramVec,
    pub request_total: IntCounterVec,
    pub plugin_errors: IntCounterVec,
    registry: Registry,
}

impl Metrics {
    pub fn new() -> Result<Self, Box<dyn std::error::Error>> {
        let registry = Registry::new();

        let request_duration = HistogramVec::new(
            HistogramOpts::new(
                "ipp_request_duration_seconds",
                "Request processing duration",
            )
            .buckets(vec![0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0]),
            &["phase"],
        )?;

        let request_total = IntCounterVec::new(
            Opts::new("ipp_requests_total", "Total requests processed"),
            &["status"],
        )?;

        let plugin_errors = IntCounterVec::new(
            Opts::new("ipp_plugin_errors_total", "Plugin errors"),
            &["plugin"],
        )?;

        registry.register(Box::new(request_duration.clone()))?;
        registry.register(Box::new(request_total.clone()))?;
        registry.register(Box::new(plugin_errors.clone()))?;

        Ok(Self {
            request_duration,
            request_total,
            plugin_errors,
            registry,
        })
    }

    pub fn encode(&self) -> String {
        let encoder = TextEncoder::new();
        let metric_families = self.registry.gather();
        let mut buffer = Vec::new();
        let _ = encoder.encode(&metric_families, &mut buffer);
        String::from_utf8_lossy(&buffer).into_owned()
    }
}

/// Serves Prometheus metrics over HTTP on the given port.
pub async fn serve_metrics(
    port: u16,
    metrics: Metrics,
    cancel: CancellationToken,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let addr: SocketAddr = format!("0.0.0.0:{}", port).parse()?;
    info!(port = port, "Starting metrics server");

    let listener = tokio::net::TcpListener::bind(addr).await?;

    loop {
        tokio::select! {
            result = listener.accept() => {
                let (mut stream, _) = result?;
                let body = metrics.encode();
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/plain; version=0.0.4\r\nContent-Length: {}\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = stream.write_all(response.as_bytes()).await;
            }
            _ = cancel.cancelled() => {
                info!("Metrics server shutting down");
                break;
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metrics_new_succeeds() {
        let metrics = Metrics::new().expect("metrics should initialize");
        // After recording a value, it should appear in output
        metrics.request_total.with_label_values(&["success"]).inc();
        assert!(metrics.encode().contains("ipp_requests_total"));
    }

    #[test]
    fn metrics_record_and_encode() {
        let metrics = Metrics::new().unwrap();
        metrics.request_total.with_label_values(&["success"]).inc();
        metrics.request_total.with_label_values(&["error"]).inc();
        metrics.request_duration.with_label_values(&["request"]).observe(0.005);
        metrics.plugin_errors.with_label_values(&["test-plugin"]).inc();

        let output = metrics.encode();
        assert!(output.contains("ipp_requests_total"), "Should contain request counter");
        assert!(output.contains("ipp_request_duration_seconds"), "Should contain duration histogram");
        assert!(output.contains("ipp_plugin_errors_total"), "Should contain plugin error counter");
        assert!(output.contains("test-plugin"), "Should contain plugin label");
    }

    #[test]
    fn metrics_encode_after_recording() {
        let metrics = Metrics::new().unwrap();
        metrics.request_total.with_label_values(&["success"]).inc();
        let output = metrics.encode();
        assert!(!output.is_empty(), "Metrics output should not be empty");
    }
}
