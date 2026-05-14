//! Envoy ext_proc gRPC stream handler.
//!
//! Processes bidirectional gRPC streams from Envoy, running the plugin chain
//! on each request/response phase. Each gRPC stream corresponds to exactly
//! one HTTP request (Envoy opens a new stream per request).

use std::sync::Arc;
use std::time::{Duration, Instant};

use envoy_types::pb::envoy::config::core::v3::{HeaderValue, HeaderValueOption};
use envoy_types::pb::envoy::service::ext_proc::v3::processing_response::Response;
use envoy_types::pb::envoy::service::ext_proc::v3::{
    body_mutation, external_processor_server::ExternalProcessor, processing_request, BodyMutation,
    BodyResponse, CommonResponse, HeaderMutation, HeadersResponse, HttpBody, HttpHeaders,
    ProcessingRequest, ProcessingResponse, TrailersResponse,
};
use ipp_framework::cycle_state::CycleState;
use ipp_framework::inference_message::{InferenceMessage, InferenceRequest, InferenceResponse};
use ipp_framework::plugin::{RequestProcessor, ResponseProcessor};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Status, Streaming};
use tracing::{error, warn};

use crate::metrics::Metrics;

const STREAM_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_BODY_SIZE: usize = 10 * 1024 * 1024; // 10 MiB

/// Envoy ext_proc gRPC server.
pub struct ExtProcServer {
    request_plugins: Arc<Vec<Box<dyn RequestProcessor>>>,
    response_plugins: Arc<Vec<Box<dyn ResponseProcessor>>>,
    metrics: Arc<Metrics>,
}

impl ExtProcServer {
    pub fn new(
        request_plugins: Vec<Box<dyn RequestProcessor>>,
        response_plugins: Vec<Box<dyn ResponseProcessor>>,
        metrics: Metrics,
    ) -> Self {
        Self {
            request_plugins: Arc::new(request_plugins),
            response_plugins: Arc::new(response_plugins),
            metrics: Arc::new(metrics),
        }
    }
}

#[tonic::async_trait]
impl ExternalProcessor for ExtProcServer {
    type ProcessStream = ReceiverStream<Result<ProcessingResponse, Status>>;

    async fn process(
        &self,
        request: Request<Streaming<ProcessingRequest>>,
    ) -> Result<tonic::Response<Self::ProcessStream>, Status> {
        let mut stream = request.into_inner();
        let (tx, rx) = mpsc::channel(4);

        let req_plugins = self.request_plugins.clone();
        let resp_plugins = self.response_plugins.clone();
        let metrics = self.metrics.clone();

        tokio::spawn(async move {
            let mut cycle_state = CycleState::new();
            let mut inference_request = InferenceRequest::new();
            let mut inference_response = InferenceResponse::new();
            let mut request_body_buf: Vec<u8> = Vec::new();
            let mut response_body_buf: Vec<u8> = Vec::new();

            loop {
                let msg = match tokio::time::timeout(STREAM_TIMEOUT, stream.message()).await {
                    Ok(Ok(Some(msg))) => msg,
                    Ok(Ok(None)) => break,
                    Ok(Err(e)) => {
                        error!(error = %e, "gRPC stream error");
                        break;
                    }
                    Err(_) => {
                        warn!("Stream timeout after {}s", STREAM_TIMEOUT.as_secs());
                        break;
                    }
                };

                let response = match msg.request {
                    Some(processing_request::Request::RequestHeaders(ref headers)) => {
                        handle_request_headers(
                            headers, &mut inference_request, &req_plugins,
                            &mut cycle_state, &metrics,
                        )
                    }
                    Some(processing_request::Request::RequestBody(ref body)) => {
                        match handle_request_body(
                            body, &mut request_body_buf, &mut inference_request,
                            &req_plugins, &mut cycle_state, &metrics, &tx,
                        ).await {
                            Some(result) => result,
                            None => { if body.end_of_stream { break } else { continue } },
                        }
                    }
                    Some(processing_request::Request::ResponseHeaders(ref headers)) => {
                        handle_response_headers(
                            headers, &mut inference_response, &resp_plugins,
                            &mut cycle_state, &metrics,
                        )
                    }
                    Some(processing_request::Request::ResponseBody(ref body)) => {
                        match handle_response_body(
                            body, &mut response_body_buf, &mut inference_response,
                            &resp_plugins, &mut cycle_state, &metrics, &tx,
                        ).await {
                            Some(result) => result,
                            None => { if body.end_of_stream { break } else { continue } },
                        }
                    }
                    Some(processing_request::Request::RequestTrailers(_)) => {
                        Ok(ProcessingResponse {
                            response: Some(Response::RequestTrailers(TrailersResponse::default())),
                            ..Default::default()
                        })
                    }
                    Some(processing_request::Request::ResponseTrailers(_)) => {
                        Ok(ProcessingResponse {
                            response: Some(Response::ResponseTrailers(TrailersResponse::default())),
                            ..Default::default()
                        })
                    }
                    _ => continue,
                };

                match response {
                    Ok(resp) => {
                        if tx.send(Ok(resp)).await.is_err() {
                            break;
                        }
                    }
                    Err(status) => {
                        let _ = tx.send(Err(status)).await;
                        break;
                    }
                }
            }
        });

        Ok(tonic::Response::new(ReceiverStream::new(rx)))
    }
}

fn handle_request_headers(
    headers: &HttpHeaders,
    inference_request: &mut InferenceRequest,
    plugins: &[Box<dyn RequestProcessor>],
    cycle_state: &mut CycleState,
    metrics: &Metrics,
) -> Result<ProcessingResponse, Status> {
    extract_headers(headers, &mut inference_request.inner);

    if headers.end_of_stream {
        let start = Instant::now();
        let result = run_request_plugins(plugins, cycle_state, inference_request, metrics);
        metrics.request_duration.with_label_values(&["request"])
            .observe(start.elapsed().as_secs_f64());
        match &result {
            Ok(_) => metrics.request_total.with_label_values(&["success"]).inc(),
            Err(_) => metrics.request_total.with_label_values(&["error"]).inc(),
        }
        if inference_request.body_mutated() {
            warn!("Plugin mutated body during headers-only request — mutation will be dropped (HeadersResponse does not support body mutations)");
        }
        // HeadersResponse cannot carry body mutations per the ext_proc proto.
        // Body mutations are only possible when Envoy sends a body phase.
        result.map(|hm| ProcessingResponse {
            response: Some(Response::RequestHeaders(HeadersResponse {
                response: Some(CommonResponse {
                    header_mutation: hm,
                    body_mutation: None,
                    ..Default::default()
                }),
            })),
            ..Default::default()
        })
    } else {
        Ok(ProcessingResponse {
            response: Some(Response::RequestHeaders(HeadersResponse::default())),
            ..Default::default()
        })
    }
}

/// Returns `Some(result)` when a response should be sent, `None` when the
/// caller should `continue` (buffering) or `break` (error already sent).
async fn handle_request_body(
    body: &HttpBody,
    buf: &mut Vec<u8>,
    inference_request: &mut InferenceRequest,
    plugins: &[Box<dyn RequestProcessor>],
    cycle_state: &mut CycleState,
    metrics: &Metrics,
    tx: &mpsc::Sender<Result<ProcessingResponse, Status>>,
) -> Option<Result<ProcessingResponse, Status>> {
    buf.extend_from_slice(&body.body);
    if buf.len() > MAX_BODY_SIZE {
        error!(size = buf.len(), max = MAX_BODY_SIZE, "Request body exceeds maximum size");
        let _ = tx.send(Err(Status::resource_exhausted(
            format!("request body exceeds maximum size of {} bytes", MAX_BODY_SIZE)
        ))).await;
        return Some(Err(Status::resource_exhausted("body too large")));
    }

    if !body.end_of_stream {
        return None;
    }

    match serde_json::from_slice::<serde_json::Value>(buf) {
        Ok(parsed) => inference_request.inner.body = parsed,
        Err(e) => {
            error!(error = %e, size = buf.len(), "Failed to parse request body as JSON");
            metrics.request_total.with_label_values(&["error"]).inc();
            let _ = tx.send(Err(Status::invalid_argument(
                format!("invalid JSON request body: {e}")
            ))).await;
            return Some(Err(Status::invalid_argument("invalid JSON")));
        }
    }

    let start = Instant::now();
    let result = run_request_plugins_body_respond(plugins, cycle_state, inference_request, metrics);
    metrics.request_duration.with_label_values(&["request"])
        .observe(start.elapsed().as_secs_f64());
    match &result {
        Ok(_) => metrics.request_total.with_label_values(&["success"]).inc(),
        Err(_) => metrics.request_total.with_label_values(&["error"]).inc(),
    }
    Some(result)
}

fn handle_response_headers(
    headers: &HttpHeaders,
    inference_response: &mut InferenceResponse,
    plugins: &[Box<dyn ResponseProcessor>],
    cycle_state: &mut CycleState,
    metrics: &Metrics,
) -> Result<ProcessingResponse, Status> {
    extract_headers(headers, &mut inference_response.inner);

    if headers.end_of_stream {
        let start = Instant::now();
        let result = run_response_plugins(plugins, cycle_state, inference_response, metrics);
        metrics.request_duration.with_label_values(&["response"])
            .observe(start.elapsed().as_secs_f64());
        match &result {
            Ok(_) => metrics.request_total.with_label_values(&["success"]).inc(),
            Err(_) => metrics.request_total.with_label_values(&["error"]).inc(),
        }
        if inference_response.body_mutated() {
            warn!("Plugin mutated body during headers-only response — mutation will be dropped (HeadersResponse does not support body mutations)");
        }
        // HeadersResponse cannot carry body mutations per the ext_proc proto.
        result.map(|hm| ProcessingResponse {
            response: Some(Response::ResponseHeaders(HeadersResponse {
                response: Some(CommonResponse {
                    header_mutation: hm,
                    body_mutation: None,
                    ..Default::default()
                }),
            })),
            ..Default::default()
        })
    } else {
        Ok(ProcessingResponse {
            response: Some(Response::ResponseHeaders(HeadersResponse::default())),
            ..Default::default()
        })
    }
}

/// Returns `Some(result)` when a response should be sent, `None` when the
/// caller should `continue` (buffering) or `break` (error already sent).
async fn handle_response_body(
    body: &HttpBody,
    buf: &mut Vec<u8>,
    inference_response: &mut InferenceResponse,
    plugins: &[Box<dyn ResponseProcessor>],
    cycle_state: &mut CycleState,
    metrics: &Metrics,
    tx: &mpsc::Sender<Result<ProcessingResponse, Status>>,
) -> Option<Result<ProcessingResponse, Status>> {
    buf.extend_from_slice(&body.body);
    if buf.len() > MAX_BODY_SIZE {
        error!(size = buf.len(), max = MAX_BODY_SIZE, "Response body exceeds maximum size");
        let _ = tx.send(Err(Status::resource_exhausted(
            format!("response body exceeds maximum size of {} bytes", MAX_BODY_SIZE)
        ))).await;
        return Some(Err(Status::resource_exhausted("body too large")));
    }

    if !body.end_of_stream {
        return None;
    }

    match serde_json::from_slice::<serde_json::Value>(buf) {
        Ok(parsed) => {
            inference_response.inner.body = parsed;
            let start = Instant::now();
            let result = run_response_plugins_body_respond(
                plugins, cycle_state, inference_response, metrics,
            );
            metrics.request_duration.with_label_values(&["response"])
                .observe(start.elapsed().as_secs_f64());
            match &result {
                Ok(_) => metrics.request_total.with_label_values(&["success"]).inc(),
                Err(_) => metrics.request_total.with_label_values(&["error"]).inc(),
            }
            Some(result)
        }
        Err(e) => {
            warn!(error = %e, size = buf.len(),
                "Failed to parse response body as JSON, passing through unmodified");
            metrics.request_total.with_label_values(&["success"]).inc();
            Some(Ok(ProcessingResponse {
                response: Some(Response::ResponseBody(BodyResponse {
                    response: Some(CommonResponse::default()),
                })),
                ..Default::default()
            }))
        }
    }
}

#[inline]
fn extract_headers(headers: &HttpHeaders, msg: &mut InferenceMessage) {
    if let Some(ref header_map) = headers.headers {
        msg.headers.reserve(header_map.headers.len());
        for hv in &header_map.headers {
            if !hv.key.is_empty() {
                let value = if !hv.raw_value.is_empty() {
                    String::from_utf8_lossy(&hv.raw_value).into_owned()
                } else {
                    hv.value.clone()
                };
                msg.headers.insert(hv.key.clone(), value);
            }
        }
    }
}

#[inline]
fn build_header_mutation(msg: &InferenceMessage) -> Option<HeaderMutation> {
    let mutated_headers = msg.mutated_headers();
    let removed_headers = msg.removed_headers();

    if mutated_headers.is_empty() && removed_headers.is_empty() {
        None
    } else {
        Some(HeaderMutation {
            set_headers: mutated_headers
                .iter()
                .map(|(k, v)| HeaderValueOption {
                    header: Some(HeaderValue {
                        key: k.clone(),
                        raw_value: v.as_bytes().to_vec(),
                        ..Default::default()
                    }),
                    ..Default::default()
                })
                .collect(),
            remove_headers: removed_headers,
        })
    }
}

fn plugin_error_to_status(e: &ipp_framework::error::PluginError) -> Status {
    match e.http_status_code() {
        400 => Status::invalid_argument(e.to_string()),
        401 => Status::unauthenticated(e.to_string()),
        404 => Status::not_found(e.to_string()),
        429 => Status::resource_exhausted(e.to_string()),
        503 => Status::unavailable(e.to_string()),
        _ => Status::internal(e.to_string()),
    }
}

fn run_request_plugins(
    plugins: &[Box<dyn RequestProcessor>],
    cycle_state: &mut CycleState,
    request: &mut InferenceRequest,
    metrics: &Metrics,
) -> Result<Option<HeaderMutation>, Status> {
    for plugin in plugins {
        if let Err(e) = plugin.process_request(cycle_state, request) {
            error!(plugin = plugin.name(), error = %e, "Request plugin failed");
            metrics.plugin_errors.with_label_values(&[plugin.name()]).inc();
            return Err(plugin_error_to_status(&e));
        }
    }
    Ok(build_header_mutation(&request.inner))
}

fn run_request_plugins_body_respond(
    plugins: &[Box<dyn RequestProcessor>],
    cycle_state: &mut CycleState,
    request: &mut InferenceRequest,
    metrics: &Metrics,
) -> Result<ProcessingResponse, Status> {
    for plugin in plugins {
        if let Err(e) = plugin.process_request(cycle_state, request) {
            error!(plugin = plugin.name(), error = %e, "Request plugin failed");
            metrics.plugin_errors.with_label_values(&[plugin.name()]).inc();
            return Err(plugin_error_to_status(&e));
        }
    }

    if request.body_mutated() {
        let body_bytes = serde_json::to_vec(&request.body)
            .map_err(|e| Status::internal(format!("failed to serialize request body: {e}")))?;
        request.set_header("content-length", body_bytes.len().to_string());
        let header_mutation = build_header_mutation(&request.inner);
        return Ok(ProcessingResponse {
            response: Some(Response::RequestBody(BodyResponse {
                response: Some(CommonResponse {
                    header_mutation,
                    body_mutation: Some(BodyMutation {
                        mutation: Some(body_mutation::Mutation::Body(body_bytes)),
                    }),
                    ..Default::default()
                }),
            })),
            ..Default::default()
        });
    }

    let header_mutation = build_header_mutation(&request.inner);
    Ok(ProcessingResponse {
        response: Some(Response::RequestBody(BodyResponse {
            response: Some(CommonResponse { header_mutation, body_mutation: None, ..Default::default() }),
        })),
        ..Default::default()
    })
}

fn run_response_plugins(
    plugins: &[Box<dyn ResponseProcessor>],
    cycle_state: &mut CycleState,
    response: &mut InferenceResponse,
    metrics: &Metrics,
) -> Result<Option<HeaderMutation>, Status> {
    for plugin in plugins {
        if let Err(e) = plugin.process_response(cycle_state, response) {
            error!(plugin = plugin.name(), error = %e, "Response plugin failed");
            metrics.plugin_errors.with_label_values(&[plugin.name()]).inc();
            return Err(plugin_error_to_status(&e));
        }
    }
    Ok(build_header_mutation(&response.inner))
}

fn run_response_plugins_body_respond(
    plugins: &[Box<dyn ResponseProcessor>],
    cycle_state: &mut CycleState,
    response: &mut InferenceResponse,
    metrics: &Metrics,
) -> Result<ProcessingResponse, Status> {
    for plugin in plugins {
        if let Err(e) = plugin.process_response(cycle_state, response) {
            error!(plugin = plugin.name(), error = %e, "Response plugin failed");
            metrics.plugin_errors.with_label_values(&[plugin.name()]).inc();
            return Err(plugin_error_to_status(&e));
        }
    }

    if response.body_mutated() {
        let body_bytes = serde_json::to_vec(&response.body)
            .map_err(|e| Status::internal(format!("failed to serialize response body: {e}")))?;
        response.set_header("content-length", body_bytes.len().to_string());
        let header_mutation = build_header_mutation(&response.inner);
        return Ok(ProcessingResponse {
            response: Some(Response::ResponseBody(BodyResponse {
                response: Some(CommonResponse {
                    header_mutation,
                    body_mutation: Some(BodyMutation {
                        mutation: Some(body_mutation::Mutation::Body(body_bytes)),
                    }),
                    ..Default::default()
                }),
            })),
            ..Default::default()
        });
    }

    let header_mutation = build_header_mutation(&response.inner);
    Ok(ProcessingResponse {
        response: Some(Response::ResponseBody(BodyResponse {
            response: Some(CommonResponse { header_mutation, body_mutation: None, ..Default::default() }),
        })),
        ..Default::default()
    })
}
