use crate::cycle_state::CycleState;
use crate::error::PluginError;
use crate::inference_message::{InferenceRequest, InferenceResponse};

/// Processes incoming requests before they are forwarded upstream.
///
/// Implementations must be `Send + Sync` — plugin instances are shared across
/// concurrent requests via `Arc`. Use interior mutability (`AtomicU64`,
/// `parking_lot::RwLock`, etc.) for any mutable state.
pub trait RequestProcessor: Send + Sync {
    /// Returns the plugin name, used for metrics labels and error logging.
    fn name(&self) -> &str;

    /// Processes a request. Plugins are invoked in chain order; an error
    /// short-circuits the chain and returns the error to Envoy.
    fn process_request(
        &self,
        cycle_state: &mut CycleState,
        request: &mut InferenceRequest,
    ) -> Result<(), PluginError>;
}

/// Processes responses before they are returned to the client.
///
/// Same concurrency contract as [`RequestProcessor`] — shared via `Arc`,
/// use interior mutability for mutable state.
pub trait ResponseProcessor: Send + Sync {
    /// Returns the plugin name, used for metrics labels and error logging.
    fn name(&self) -> &str;

    /// Processes a response. Plugins are invoked in chain order; an error
    /// short-circuits the chain and returns the error to Envoy.
    fn process_response(
        &self,
        cycle_state: &mut CycleState,
        response: &mut InferenceResponse,
    ) -> Result<(), PluginError>;
}
