use std::net::SocketAddr;

use tokio_util::sync::CancellationToken;
use tonic::transport::Server;
use tonic_health::server::health_reporter;
use tracing::info;

/// Starts a gRPC health check server that reports SERVING status.
pub async fn serve_health(
    port: u16,
    cancel: CancellationToken,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let (health_reporter, health_service) = health_reporter();

    health_reporter
        .set_service_status("", tonic_health::ServingStatus::Serving)
        .await;

    let addr: SocketAddr = format!("0.0.0.0:{}", port).parse()?;
    info!(port = port, "Starting gRPC health check server (status: SERVING)");

    Server::builder()
        .add_service(health_service)
        .serve_with_shutdown(addr, cancel.cancelled())
        .await?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn serve_health_function_exists_and_is_callable() {
        let _ = serve_health as fn(u16, CancellationToken) -> _;
    }
}
