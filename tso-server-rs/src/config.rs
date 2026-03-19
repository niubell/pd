//! Process configuration for `tso-server-rs`.

use std::ffi::OsString;
use std::fs;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use clap::Parser;
use humantime::parse_duration;
use serde::{Deserialize, Serialize};
use tracing::warn;
use url::Url;

const MIN_TSO_UPDATE_PHYSICAL_INTERVAL: Duration = Duration::from_millis(1);
const MAX_TSO_UPDATE_PHYSICAL_INTERVAL: Duration = Duration::from_secs(10);

fn parse_human_duration(value: &str) -> Result<Duration, String> {
    parse_duration(value).map_err(|err| err.to_string())
}

fn default_name() -> String {
    "tso".to_string()
}

fn default_backend_endpoints() -> String {
    "http://127.0.0.1:2379".to_string()
}

fn default_listen_addr() -> String {
    "http://127.0.0.1:3379".to_string()
}

fn default_lease() -> i64 {
    5
}

fn default_tso_save_interval() -> Duration {
    Duration::from_secs(5)
}

fn default_tso_update_physical_interval() -> Duration {
    Duration::from_millis(50)
}

fn default_max_reset_ts_gap() -> Duration {
    Duration::from_secs(24 * 60 * 60)
}

fn default_log_level() -> String {
    "info".to_string()
}

fn default_log_config() -> LogConfig {
    LogConfig {
        level: default_log_level(),
    }
}

fn supports_test_only_flags() -> bool {
    cfg!(debug_assertions)
}

/// Log configuration exposed by `/tso/api/v1/config`.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default)]
pub struct LogConfig {
    #[serde(rename = "level")]
    pub level: String,
}

impl Default for LogConfig {
    fn default() -> Self {
        default_log_config()
    }
}

/// Runtime configuration for the TSO Rust service.
#[derive(Clone, Debug, Deserialize, Parser, Serialize)]
#[serde(default)]
#[command(
    name = "tso-server-rs",
    about = "Rust implementation of PD TSO microservice"
)]
pub struct Config {
    #[arg(long, default_value_t = default_name())]
    #[serde(rename = "name")]
    pub name: String,

    #[arg(long, default_value_t = default_backend_endpoints())]
    #[serde(rename = "backend-endpoints")]
    pub backend_endpoints: String,

    #[arg(long, default_value_t = default_listen_addr())]
    #[serde(rename = "listen-addr")]
    pub listen_addr: String,

    #[arg(long)]
    #[serde(rename = "advertise-listen-addr")]
    pub advertise_listen_addr: Option<String>,

    #[arg(long, default_value_t = default_lease())]
    #[serde(rename = "lease")]
    pub lease: i64,

    #[arg(long, value_parser = parse_human_duration, default_value = "5s")]
    #[serde(rename = "tso-save-interval", with = "go_duration_serde")]
    pub tso_save_interval: Duration,

    #[arg(long, value_parser = parse_human_duration, default_value = "50ms")]
    #[serde(rename = "tso-update-physical-interval", with = "go_duration_serde")]
    pub tso_update_physical_interval: Duration,

    #[arg(long, value_parser = parse_human_duration, default_value = "24h")]
    #[serde(rename = "max-gap-reset-ts", with = "go_duration_serde")]
    pub max_reset_ts_gap: Duration,

    #[arg(long)]
    #[serde(skip)]
    pub config: Option<String>,

    #[arg(long, default_value_t = default_log_level())]
    #[serde(skip)]
    pub log_level: String,

    #[arg(long, hide = true, default_value_t = false)]
    #[serde(skip)]
    pub enable_test_endpoints: bool,

    #[arg(long, hide = true, default_value_t = false)]
    #[serde(skip)]
    pub test_fast_timers: bool,

    #[arg(skip = default_log_config())]
    #[serde(default = "default_log_config", rename = "log")]
    pub log: LogConfig,
}

impl Config {
    /// Loads the configuration from CLI and optional TOML file.
    pub fn load() -> Result<Self> {
        Self::load_from_args(std::env::args_os())
    }

    fn load_from_args<I, T>(args: I) -> Result<Self>
    where
        I: IntoIterator<Item = T>,
        T: Into<OsString> + Clone,
    {
        let mut config = Self::try_parse_from(args)?;
        if let Some(path) = &config.config {
            let content = fs::read_to_string(path)
                .with_context(|| format!("failed to read config file {path}"))?;
            let mut from_file: Self = toml::from_str(&content)
                .with_context(|| format!("failed to parse config file {path}"))?;
            from_file.config = config.config.take();
            if config.name != default_name() {
                from_file.name = config.name;
            }
            if config.backend_endpoints != default_backend_endpoints() {
                from_file.backend_endpoints = config.backend_endpoints;
            }
            if config.listen_addr != default_listen_addr() {
                from_file.listen_addr = config.listen_addr;
            }
            if config.advertise_listen_addr.is_some() {
                from_file.advertise_listen_addr = config.advertise_listen_addr;
            }
            if config.lease != default_lease() {
                from_file.lease = config.lease;
            }
            if config.tso_save_interval != default_tso_save_interval() {
                from_file.tso_save_interval = config.tso_save_interval;
            }
            if config.tso_update_physical_interval != default_tso_update_physical_interval() {
                from_file.tso_update_physical_interval = config.tso_update_physical_interval;
            }
            if config.max_reset_ts_gap != default_max_reset_ts_gap() {
                from_file.max_reset_ts_gap = config.max_reset_ts_gap;
            }
            if config.log_level != default_log_level() {
                from_file.log.level = config.log_level;
            }
            from_file.enable_test_endpoints = config.enable_test_endpoints;
            from_file.test_fast_timers = config.test_fast_timers;
            config = from_file;
        } else {
            config.log = LogConfig {
                level: config.log_level.clone(),
            };
        }
        config.normalize()?;
        Ok(config)
    }

    /// Returns the advertise listen address, defaulting to `listen_addr`.
    pub fn advertise_listen_addr(&self) -> &str {
        self.advertise_listen_addr
            .as_deref()
            .unwrap_or(self.listen_addr.as_str())
    }

    /// Returns all configured etcd endpoints.
    pub fn backend_endpoint_list(&self) -> Vec<String> {
        self.backend_endpoints
            .split(',')
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(ToOwned::to_owned)
            .collect()
    }

    /// Returns the listening socket address.
    pub fn listen_socket_addr(&self) -> Result<std::net::SocketAddr> {
        let url = Url::parse(&self.listen_addr)?;
        url.socket_addrs(|| None)?
            .into_iter()
            .next()
            .context("listen address has no socket address")
    }

    /// Updates the log level string reported by `/config`.
    pub fn set_log_level(&mut self, level: String) {
        self.log.level = level.clone();
        self.log_level = level;
    }

    fn normalize(&mut self) -> Result<()> {
        if !supports_test_only_flags() && (self.enable_test_endpoints || self.test_fast_timers) {
            bail!("test-only flags are unavailable in release builds");
        }
        if self.advertise_listen_addr.is_none() {
            self.advertise_listen_addr = Some(self.listen_addr.clone());
        }
        if self.log.level.is_empty() {
            self.log.level = default_log_level();
        }
        if self.tso_update_physical_interval > MAX_TSO_UPDATE_PHYSICAL_INTERVAL {
            self.tso_update_physical_interval = MAX_TSO_UPDATE_PHYSICAL_INTERVAL;
        } else if self.tso_update_physical_interval < MIN_TSO_UPDATE_PHYSICAL_INTERVAL {
            self.tso_update_physical_interval = MIN_TSO_UPDATE_PHYSICAL_INTERVAL;
        }
        if self.tso_update_physical_interval != default_tso_update_physical_interval() {
            warn!(
                ?self.tso_update_physical_interval,
                "tso update physical interval is non-default"
            );
        }
        Url::parse(&self.listen_addr).context("invalid listen-addr")?;
        Url::parse(self.advertise_listen_addr()).context("invalid advertise-listen-addr")?;
        for endpoint in self.backend_endpoint_list() {
            Url::parse(&endpoint)
                .with_context(|| format!("invalid backend endpoint {endpoint}"))?;
        }
        Ok(())
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            name: default_name(),
            backend_endpoints: default_backend_endpoints(),
            listen_addr: default_listen_addr(),
            advertise_listen_addr: Some(default_listen_addr()),
            lease: default_lease(),
            tso_save_interval: default_tso_save_interval(),
            tso_update_physical_interval: default_tso_update_physical_interval(),
            max_reset_ts_gap: default_max_reset_ts_gap(),
            config: None,
            log_level: default_log_level(),
            enable_test_endpoints: false,
            test_fast_timers: false,
            log: LogConfig {
                level: default_log_level(),
            },
        }
    }
}

fn format_go_duration(value: Duration) -> String {
    if value.is_zero() {
        return "0s".to_string();
    }

    let mut remaining_secs = value.as_secs();
    let mut remaining_nanos = u64::from(value.subsec_nanos());
    let mut parts = String::new();

    let hours = remaining_secs / 3600;
    if hours > 0 {
        parts.push_str(&format!("{hours}h"));
        remaining_secs %= 3600;
    }

    let minutes = remaining_secs / 60;
    if minutes > 0 {
        parts.push_str(&format!("{minutes}m"));
        remaining_secs %= 60;
    }

    if remaining_secs > 0 {
        parts.push_str(&format!("{remaining_secs}s"));
    }

    let millis = remaining_nanos / 1_000_000;
    if millis > 0 {
        parts.push_str(&format!("{millis}ms"));
        remaining_nanos %= 1_000_000;
    }

    let micros = remaining_nanos / 1_000;
    if micros > 0 {
        parts.push_str(&format!("{micros}us"));
        remaining_nanos %= 1_000;
    }

    if remaining_nanos > 0 {
        parts.push_str(&format!("{remaining_nanos}ns"));
    }

    parts
}

mod go_duration_serde {
    use std::time::Duration;

    use serde::{Deserialize, Deserializer, Serializer};

    use super::{format_go_duration, parse_duration};

    pub fn serialize<S>(value: &Duration, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&format_go_duration(*value))
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Duration, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        parse_duration(&value).map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::time::{SystemTime, UNIX_EPOCH};

    use super::*;

    fn write_temp_config(contents: &str) -> PathBuf {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!("tso-server-rs-config-{unique}.toml"));
        fs::write(&path, contents).unwrap();
        path
    }

    #[test]
    fn test_default_config() {
        let config = Config::default();
        assert_eq!(config.name, "tso");
        assert_eq!(config.backend_endpoints, "http://127.0.0.1:2379");
        assert_eq!(config.listen_addr, "http://127.0.0.1:3379");
        assert_eq!(config.advertise_listen_addr(), "http://127.0.0.1:3379");
        assert_eq!(config.lease, 5);
        assert_eq!(config.tso_save_interval, Duration::from_secs(5));
    }

    #[test]
    fn test_default_log_config() {
        assert_eq!(LogConfig::default().level, "info");
    }

    #[test]
    fn test_config_json_uses_go_parseable_durations() {
        let encoded = serde_json::to_string(&Config::default()).unwrap();
        assert!(encoded.contains(r#""tso-save-interval":"5s""#));
        assert!(encoded.contains(r#""tso-update-physical-interval":"50ms""#));
        assert!(encoded.contains(r#""max-gap-reset-ts":"24h""#));
    }

    #[test]
    fn test_tso_update_physical_interval_is_clamped_to_minimum() {
        let mut config = Config {
            tso_update_physical_interval: Duration::from_micros(500),
            ..Config::default()
        };

        config.normalize().unwrap();

        assert_eq!(
            config.tso_update_physical_interval,
            Duration::from_millis(1)
        );
    }

    #[test]
    fn test_tso_update_physical_interval_is_clamped_to_maximum() {
        let mut config = Config {
            tso_update_physical_interval: Duration::from_secs(11),
            ..Config::default()
        };

        config.normalize().unwrap();

        assert_eq!(config.tso_update_physical_interval, Duration::from_secs(10));
    }

    #[test]
    fn test_hidden_test_flags_are_parsed() {
        let result = Config::load_from_args([
            "tso-server-rs",
            "--enable-test-endpoints",
            "--test-fast-timers",
        ]);
        if supports_test_only_flags() {
            let config = result.unwrap();
            assert!(config.enable_test_endpoints);
            assert!(config.test_fast_timers);
        } else {
            assert_eq!(
                result.unwrap_err().to_string(),
                "test-only flags are unavailable in release builds"
            );
        }
    }

    #[test]
    fn test_load_from_args_merges_file_and_cli_overrides() {
        let path = write_temp_config(
            r#"
name = "from-file"
backend-endpoints = "http://127.0.0.1:1234, http://127.0.0.1:1235"
listen-addr = "http://127.0.0.1:3379"
advertise-listen-addr = "http://127.0.0.1:3380"
lease = 9
tso-save-interval = "6s"
tso-update-physical-interval = "12s"
max-gap-reset-ts = "48h"

[log]
level = "warn"
"#,
        );

        let config = Config::load_from_args([
            "tso-server-rs",
            "--config",
            path.to_str().unwrap(),
            "--name",
            "from-cli",
            "--lease",
            "7",
            "--log-level",
            "error",
        ])
        .unwrap();

        assert_eq!(config.name, "from-cli");
        assert_eq!(
            config.backend_endpoint_list(),
            vec![
                "http://127.0.0.1:1234".to_string(),
                "http://127.0.0.1:1235".to_string()
            ]
        );
        assert_eq!(config.advertise_listen_addr(), "http://127.0.0.1:3380");
        assert_eq!(config.lease, 7);
        assert_eq!(config.tso_save_interval, Duration::from_secs(6));
        assert_eq!(config.tso_update_physical_interval, Duration::from_secs(10));
        assert_eq!(config.max_reset_ts_gap, Duration::from_secs(48 * 60 * 60));
        assert_eq!(config.log.level, "error");

        fs::remove_file(path).unwrap();
    }

    #[test]
    fn test_load_from_args_applies_test_only_flags_only_in_debug_builds() {
        let result = Config::load_from_args([
            "tso-server-rs",
            "--enable-test-endpoints",
            "--test-fast-timers",
        ]);
        if supports_test_only_flags() {
            let config = result.unwrap();
            assert!(config.enable_test_endpoints);
            assert!(config.test_fast_timers);
        } else {
            assert_eq!(
                result.unwrap_err().to_string(),
                "test-only flags are unavailable in release builds"
            );
        }
    }

    #[test]
    fn test_load_from_args_without_file_uses_log_level() {
        let config = Config::load_from_args(["tso-server-rs", "--log-level", "warn"]).unwrap();
        assert_eq!(config.log.level, "warn");
        assert_eq!(config.log_level, "warn");
    }

    #[test]
    fn test_load_from_args_cli_overrides_file_for_all_duration_and_addr_fields() {
        let path = write_temp_config(
            r#"
backend-endpoints = "http://127.0.0.1:1234"
listen-addr = "http://127.0.0.1:3379"
advertise-listen-addr = "http://127.0.0.1:3380"
tso-save-interval = "5s"
tso-update-physical-interval = "50ms"
max-gap-reset-ts = "24h"
"#,
        );

        let config = Config::load_from_args([
            "tso-server-rs",
            "--config",
            path.to_str().unwrap(),
            "--backend-endpoints",
            "http://127.0.0.1:22379",
            "--listen-addr",
            "http://127.0.0.1:12379",
            "--advertise-listen-addr",
            "http://127.0.0.1:12380",
            "--tso-save-interval",
            "7s",
            "--tso-update-physical-interval",
            "2s",
            "--max-reset-ts-gap",
            "72h",
        ])
        .unwrap();

        assert_eq!(
            config.backend_endpoint_list(),
            vec!["http://127.0.0.1:22379"]
        );
        assert_eq!(config.listen_addr, "http://127.0.0.1:12379");
        assert_eq!(config.advertise_listen_addr(), "http://127.0.0.1:12380");
        assert_eq!(config.tso_save_interval, Duration::from_secs(7));
        assert_eq!(config.tso_update_physical_interval, Duration::from_secs(2));
        assert_eq!(config.max_reset_ts_gap, Duration::from_secs(72 * 60 * 60));

        fs::remove_file(path).unwrap();
    }

    #[test]
    fn test_load_from_args_rejects_missing_config_file() {
        let error =
            Config::load_from_args(["tso-server-rs", "--config", "/definitely/missing/tso.toml"])
                .unwrap_err();
        assert!(error.to_string().contains("failed to read config file"));
    }

    #[test]
    fn test_load_from_args_rejects_invalid_backend_endpoint() {
        let error = Config::load_from_args(["tso-server-rs", "--backend-endpoints", "not-a-url"])
            .unwrap_err();
        assert!(error.to_string().contains("invalid backend endpoint"));
    }

    #[test]
    fn test_load_from_args_rejects_invalid_config_file_contents() {
        let path = write_temp_config("lease = \"not-a-number\"");
        let error = Config::load_from_args(["tso-server-rs", "--config", path.to_str().unwrap()])
            .unwrap_err();
        assert!(error.to_string().contains("failed to parse config file"));
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn test_load_from_args_rejects_invalid_listen_addr() {
        let error =
            Config::load_from_args(["tso-server-rs", "--listen-addr", "not-a-url"]).unwrap_err();
        assert!(error.to_string().contains("invalid listen-addr"));
    }

    #[test]
    fn test_load_from_args_rejects_invalid_advertise_addr() {
        let error =
            Config::load_from_args(["tso-server-rs", "--advertise-listen-addr", "not-a-url"])
                .unwrap_err();
        assert!(error.to_string().contains("invalid advertise-listen-addr"));
    }

    #[test]
    fn test_listen_socket_addr_requires_socket_address() {
        let config = Config {
            listen_addr: "unix:///tmp/tso.sock".to_string(),
            ..Config::default()
        };
        let error = config.listen_socket_addr().unwrap_err();
        assert!(!error.to_string().is_empty());
    }

    #[test]
    fn test_set_log_level_updates_both_fields() {
        let mut config = Config::default();
        config.set_log_level("error".to_string());
        assert_eq!(config.log.level, "error");
        assert_eq!(config.log_level, "error");
    }

    #[test]
    fn test_format_go_duration_covers_all_units() {
        assert_eq!(format_go_duration(Duration::ZERO), "0s");
        assert_eq!(
            format_go_duration(Duration::from_secs(3723) + Duration::from_nanos(4_005_006)),
            "1h2m3s4ms5us6ns"
        );
    }

    #[test]
    fn test_normalize_fills_missing_advertise_addr_and_log_level() {
        let mut config = Config {
            advertise_listen_addr: None,
            log: LogConfig {
                level: String::new(),
            },
            ..Config::default()
        };

        config.normalize().unwrap();

        assert_eq!(config.advertise_listen_addr(), config.listen_addr);
        assert_eq!(config.log.level, "info");
    }
}
