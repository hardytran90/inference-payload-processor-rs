use std::fmt;

#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum ErrorCode {
    BadRequest,
    NotFound,
    RateLimited,
    Unauthenticated,
    Unavailable,
    Internal,
}

impl fmt::Display for ErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ErrorCode::BadRequest => write!(f, "bad_request"),
            ErrorCode::NotFound => write!(f, "not_found"),
            ErrorCode::RateLimited => write!(f, "rate_limited"),
            ErrorCode::Unauthenticated => write!(f, "unauthenticated"),
            ErrorCode::Unavailable => write!(f, "unavailable"),
            ErrorCode::Internal => write!(f, "internal"),
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error("{code}: {msg}")]
pub struct PluginError {
    pub code: ErrorCode,
    pub msg: String,
}

impl PluginError {
    pub fn bad_request(msg: impl Into<String>) -> Self {
        Self {
            code: ErrorCode::BadRequest,
            msg: msg.into(),
        }
    }

    pub fn not_found(msg: impl Into<String>) -> Self {
        Self {
            code: ErrorCode::NotFound,
            msg: msg.into(),
        }
    }

    pub fn rate_limited(msg: impl Into<String>) -> Self {
        Self {
            code: ErrorCode::RateLimited,
            msg: msg.into(),
        }
    }

    pub fn unauthenticated(msg: impl Into<String>) -> Self {
        Self {
            code: ErrorCode::Unauthenticated,
            msg: msg.into(),
        }
    }

    pub fn unavailable(msg: impl Into<String>) -> Self {
        Self {
            code: ErrorCode::Unavailable,
            msg: msg.into(),
        }
    }

    pub fn internal(msg: impl Into<String>) -> Self {
        Self {
            code: ErrorCode::Internal,
            msg: msg.into(),
        }
    }

    pub fn http_status_code(&self) -> u16 {
        match self.code {
            ErrorCode::BadRequest => 400,
            ErrorCode::Unauthenticated => 401,
            ErrorCode::NotFound => 404,
            ErrorCode::RateLimited => 429,
            ErrorCode::Unavailable => 503,
            ErrorCode::Internal => 500,
        }
    }
}

#[cfg(test)]
mod error_code_tests {
    use super::*;

    #[test]
    fn bad_request_maps_to_400() {
        let e = PluginError::bad_request("test");
        assert_eq!(e.http_status_code(), 400);
    }

    #[test]
    fn not_found_maps_to_404() {
        let e = PluginError::not_found("test");
        assert_eq!(e.http_status_code(), 404);
    }

    #[test]
    fn rate_limited_maps_to_429() {
        let e = PluginError::rate_limited("test");
        assert_eq!(e.http_status_code(), 429);
    }

    #[test]
    fn unauthenticated_maps_to_401() {
        let e = PluginError::unauthenticated("test");
        assert_eq!(e.http_status_code(), 401);
    }

    #[test]
    fn unavailable_maps_to_503() {
        let e = PluginError::unavailable("test");
        assert_eq!(e.http_status_code(), 503);
    }

    #[test]
    fn internal_maps_to_500() {
        let e = PluginError::internal("test");
        assert_eq!(e.http_status_code(), 500);
    }

    #[test]
    fn error_display_includes_code_and_message() {
        let e = PluginError::bad_request("model field is required");
        let display = e.to_string();
        assert!(display.contains("bad_request"), "Display should include code: {display}");
        assert!(display.contains("model field is required"), "Display should include message: {display}");
    }
}
