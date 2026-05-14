//! Core framework for the Inference Payload Processor (IPP).
//!
//! Provides plugin traits, per-request state management, and the
//! `InferenceMessage` abstraction for header/body mutation tracking.
//!
//! Currently supports buffered (non-streaming) JSON request/response bodies.
//! Streaming (SSE) support is planned for a future version.

pub mod cycle_state;
pub mod error;
pub mod inference_message;
pub mod plugin;
pub mod provider;
pub mod state_keys;
