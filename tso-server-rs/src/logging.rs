//! Logging setup and runtime log-level reload support.

use std::sync::OnceLock;

use anyhow::{anyhow, Context, Result};
use tracing_subscriber::fmt;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::reload;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{EnvFilter, Registry};

static RELOAD_HANDLE: OnceLock<reload::Handle<EnvFilter, Registry>> = OnceLock::new();

fn normalized_directive(level: &str) -> Option<&'static str> {
    match level.to_ascii_lowercase().as_str() {
        "fatal" => Some("error"),
        "error" => Some("error"),
        "warn" | "warning" => Some("warn"),
        "info" => Some("info"),
        "debug" => Some("debug"),
        _ => None,
    }
}

/// Initializes process logging and installs the runtime reload handle.
pub fn init(default_level: &str) -> Result<()> {
    let default_directive = normalized_directive(default_level)
        .ok_or_else(|| anyhow!("log level {default_level} is illegal"))?;
    let filter = EnvFilter::try_from_default_env()
        .or_else(|_| EnvFilter::try_new(default_directive))
        .context("failed to build tracing filter")?;
    let (filter_layer, handle) = reload::Layer::new(filter);
    tracing_subscriber::registry()
        .with(filter_layer)
        .with(fmt::layer())
        .try_init()
        .context("failed to initialize tracing subscriber")?;
    RELOAD_HANDLE
        .set(handle)
        .map_err(|_| anyhow!("logging is already initialized"))?;
    Ok(())
}

/// Applies a new runtime log level accepted by the Go TSO API.
pub fn set_level(level: &str) -> Result<()> {
    let directive =
        normalized_directive(level).ok_or_else(|| anyhow!("log level {level} is illegal"))?;
    let handle = RELOAD_HANDLE.get().context("logging is not initialized")?;
    let filter = EnvFilter::try_new(directive)
        .with_context(|| format!("failed to parse log level {level}"))?;
    handle
        .reload(filter)
        .context("failed to reload tracing filter")?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{init, normalized_directive, set_level};

    #[test]
    fn test_normalized_directive_accepts_go_aliases() {
        assert_eq!(normalized_directive("warning"), Some("warn"));
        assert_eq!(normalized_directive("fatal"), Some("error"));
        assert_eq!(normalized_directive("DEBUG"), Some("debug"));
    }

    #[test]
    fn test_normalized_directive_rejects_unknown_level() {
        assert_eq!(normalized_directive("trace"), None);
    }

    #[test]
    fn test_init_and_set_level_validate_runtime_inputs() {
        assert!(init("trace")
            .unwrap_err()
            .to_string()
            .contains("log level trace is illegal"));

        init("info").unwrap();
        set_level("warning").unwrap();
        assert!(set_level("trace")
            .unwrap_err()
            .to_string()
            .contains("log level trace is illegal"));
        assert!(init("info")
            .unwrap_err()
            .to_string()
            .contains("failed to initialize tracing subscriber"));
    }
}
