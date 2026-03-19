use std::future::Future;

use anyhow::Result;

use tso_server_rs::config::Config;
use tso_server_rs::logging;
use tso_server_rs::server::serve;

async fn run_with<F, Fut>(config: Config, serve_fn: F) -> Result<()>
where
    F: FnOnce(Config) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    logging::init(config.log.level.as_str())?;
    serve_fn(config).await
}

async fn run(config: Config) -> Result<()> {
    run_with(config, serve).await
}

#[tokio::main]
async fn main() -> Result<()> {
    let config = Config::load()?;
    run(config).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_run_rejects_illegal_log_level() {
        let mut config = Config::default();
        config.set_log_level("trace".to_string());

        let error = run(config).await.unwrap_err();
        assert!(error.to_string().contains("log level trace is illegal"));
    }

    #[tokio::test]
    async fn test_run_with_invokes_server_function() {
        let config = Config::default();
        let expected_addr = config.listen_addr.clone();

        run_with(config, |config| async move {
            assert_eq!(config.listen_addr, expected_addr);
            Ok(())
        })
        .await
        .unwrap();
    }
}
