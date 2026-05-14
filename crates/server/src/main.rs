use std::net::SocketAddr;

use anyhow::Result;
use clap::Parser;
use envoy_types::pb::envoy::service::ext_proc::v3::external_processor_server::ExternalProcessorServer;
use ipp_framework::plugin::{RequestProcessor, ResponseProcessor};
use ipp_server::{ext_proc_handler::ExtProcServer, health, metrics};
use tokio_util::sync::CancellationToken;
use tonic::transport::Server;
use tracing::{error, info};

type PluginChain = (Vec<Box<dyn RequestProcessor>>, Vec<Box<dyn ResponseProcessor>>);

#[derive(Parser, Debug)]
#[command(
    name = "ipp-server",
    about = "Rust ext_proc server for AI Gateway payload processing"
)]
struct Cli {
    #[arg(long, default_value = "9004", help = "gRPC ext_proc port")]
    grpc_port: u16,

    #[arg(long, default_value = "9005", help = "Health check port")]
    health_port: u16,

    #[arg(long, default_value = "9090", help = "Prometheus metrics port")]
    metrics_port: u16,
}

fn build_plugins() -> Result<PluginChain> {
    use ipp_plugins::body_field_to_header::BodyFieldToHeaderPlugin;

    let body_to_header = BodyFieldToHeaderPlugin::new("model", "X-Gateway-Model-Name")?;

    let request_plugins: Vec<Box<dyn RequestProcessor>> = vec![
        Box::new(body_to_header),
    ];

    let response_plugins: Vec<Box<dyn ResponseProcessor>> = vec![];

    Ok((request_plugins, response_plugins))
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();

    let cli = Cli::parse();

    info!("Starting IPP Rust ext_proc server");

    let (request_plugins, response_plugins) = build_plugins()?;

    let metrics_instance = metrics::Metrics::new()
        .map_err(|e| anyhow::anyhow!("Failed to initialize metrics: {}", e))?;

    let cancel = CancellationToken::new();

    let health_port = cli.health_port;
    let health_cancel = cancel.clone();
    let health_handle = tokio::spawn(async move {
        if let Err(e) = health::serve_health(health_port, health_cancel).await {
            error!(error = %e, "Health server failed");
        }
    });

    let metrics_port = cli.metrics_port;
    let metrics_clone = metrics_instance.clone();
    let metrics_cancel = cancel.clone();
    let metrics_handle = tokio::spawn(async move {
        if let Err(e) = metrics::serve_metrics(metrics_port, metrics_clone, metrics_cancel).await {
            error!(error = %e, "Metrics server failed");
        }
    });

    let ext_proc = ExtProcServer::new(request_plugins, response_plugins, metrics_instance);
    let addr: SocketAddr = format!("0.0.0.0:{}", cli.grpc_port).parse()?;

    info!(
        grpc_port = cli.grpc_port,
        health_port = cli.health_port,
        metrics_port = cli.metrics_port,
        "Starting gRPC ext_proc server"
    );

    let shutdown = {
        let cancel = cancel.clone();
        async move {
            if let Err(e) = tokio::signal::ctrl_c().await {
                error!(error = %e, "Failed to install signal handler");
                return;
            }
            info!("Received shutdown signal, draining connections...");
            cancel.cancel();
        }
    };

    tokio::select! {
        result = Server::builder()
            .add_service(ExternalProcessorServer::new(ext_proc))
            .serve_with_shutdown(addr, shutdown) => {
            cancel.cancel();
            result?;
        }
        _ = health_handle => {
            error!("Health server exited unexpectedly");
        }
        _ = metrics_handle => {
            error!("Metrics server exited unexpectedly");
        }
    }

    info!("Server shutdown complete");
    Ok(())
}
