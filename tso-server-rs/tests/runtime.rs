use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Mutex, Once, OnceLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use etcd_client::{Client as EtcdClient, DeleteOptions, PutOptions};
use http::Method;
use http_body_util::{BodyExt, Full};
use hyper::StatusCode;
use hyper_util::client::legacy::{connect::HttpConnector, Client as HyperClient};
use hyper_util::rt::TokioExecutor;
use serde_json::Value;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::sleep;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Code;

use tso_server_rs::codec::{
    encode_keyspace_group, encode_timestamp_ns, KeyspaceGroup, KeyspaceGroupMember,
};
use tso_server_rs::config::Config;
use tso_server_rs::logging;
use tso_server_rs::oracle::compose_tso;
use tso_server_rs::path::{
    cluster_id_path, keyspace_group_membership_path, timestamp_path, DEFAULT_KEYSPACE_GROUP_ID,
};
use tso_server_rs::proto::tsopb::tso_client::TsoClient;
use tso_server_rs::proto::tsopb::{
    FindGroupByKeyspaceIdRequest, GetMinTsRequest, RequestHeader, TsoRequest,
};
use tso_server_rs::server::serve_with_shutdown;

static TEST_LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
static LOGGING_INIT: Once = Once::new();
static GO_HELPER_BUILD: OnceLock<Result<PathBuf, String>> = OnceLock::new();

type HttpClient = HyperClient<HttpConnector, Full<Bytes>>;

fn test_lock() -> &'static tokio::sync::Mutex<()> {
    TEST_LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
}

fn ensure_logging() {
    LOGGING_INIT.call_once(|| {
        let _ = logging::init("info");
    });
}

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crate should live under the repo root")
        .to_path_buf()
}

fn go_helper_binary() -> PathBuf {
    match GO_HELPER_BUILD.get_or_init(build_go_helper) {
        Ok(path) => path.clone(),
        Err(error) => panic!("failed to build embedded etcd helper: {error}"),
    }
}

fn build_go_helper() -> Result<PathBuf, String> {
    let repo_root = repo_root();
    let target_dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join("test-helpers");
    std::fs::create_dir_all(&target_dir)
        .map_err(|error| format!("failed to create helper target dir: {error}"))?;
    let binary = target_dir.join("embed-etcd-helper");
    let gocache = target_dir.join("go-cache");
    std::fs::create_dir_all(&gocache)
        .map_err(|error| format!("failed to create go cache dir: {error}"))?;

    let output = Command::new("go")
        .current_dir(repo_root)
        .env("GOCACHE", gocache)
        .arg("build")
        .arg("-o")
        .arg(&binary)
        .arg("./tso-server-rs/tests/embed-etcd-helper")
        .output()
        .map_err(|error| format!("failed to spawn go build: {error}"))?;
    if output.status.success() {
        return Ok(binary);
    }
    Err(format!(
        "go build exited with {status}: stdout={stdout} stderr={stderr}",
        status = output.status,
        stdout = String::from_utf8_lossy(&output.stdout),
        stderr = String::from_utf8_lossy(&output.stderr),
    ))
}

fn alloc_http_addr() -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    format!("http://{addr}")
}

fn http_client() -> HttpClient {
    let connector = HttpConnector::new();
    HyperClient::builder(TokioExecutor::new()).build(connector)
}

async fn http_request_result(
    method: Method,
    url: &str,
    body: impl Into<Bytes>,
    content_type: Option<&str>,
) -> Result<(StatusCode, String), hyper_util::client::legacy::Error> {
    let mut request = http::Request::builder().method(method).uri(url);
    if let Some(content_type) = content_type {
        request = request.header(http::header::CONTENT_TYPE, content_type);
    }
    let response = http_client()
        .request(request.body(Full::new(body.into())).unwrap())
        .await?;
    let status = response.status();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    Ok((status, String::from_utf8(body.to_vec()).unwrap()))
}

async fn http_request(
    method: Method,
    url: &str,
    body: impl Into<Bytes>,
    content_type: Option<&str>,
) -> (StatusCode, String) {
    http_request_result(method, url, body, content_type)
        .await
        .unwrap()
}

async fn http_get_json(url: &str) -> Value {
    let (status, body) = http_request(Method::GET, url, Bytes::new(), None).await;
    assert_eq!(status, StatusCode::OK, "unexpected GET {url} body: {body}");
    serde_json::from_str(&body).unwrap()
}

async fn eventually<F, Fut>(name: &str, timeout: Duration, predicate: F)
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = Instant::now() + timeout;
    loop {
        if predicate().await {
            return;
        }
        if Instant::now() >= deadline {
            panic!("{name} not met within {:?}", timeout);
        }
        sleep(Duration::from_millis(50)).await;
    }
}

struct EmbeddedEtcd {
    endpoint: String,
    child: Mutex<Child>,
}

impl EmbeddedEtcd {
    fn start() -> Self {
        let binary = go_helper_binary();
        let mut child = Command::new(binary)
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("failed to start embedded etcd helper");
        let stdout = child.stdout.take().expect("helper stdout should be piped");
        let mut line = String::new();
        let read = BufReader::new(stdout)
            .read_line(&mut line)
            .expect("failed to read helper readiness");
        assert!(
            read > 0,
            "embedded etcd helper exited before becoming ready"
        );
        let ready: Value = serde_json::from_str(&line).expect("helper should emit readiness json");
        Self {
            endpoint: ready["endpoint"].as_str().unwrap().to_string(),
            child: Mutex::new(child),
        }
    }
}

impl Drop for EmbeddedEtcd {
    fn drop(&mut self) {
        let mut child = self.child.lock().unwrap();
        let _ = child.kill();
        let _ = child.wait();
    }
}

async fn etcd_client(endpoint: &str) -> EtcdClient {
    EtcdClient::connect([endpoint.to_string()], None)
        .await
        .unwrap()
}

async fn put_cluster_id(endpoint: &str, cluster_id: u64) {
    let mut client = etcd_client(endpoint).await;
    client
        .put(
            cluster_id_path(),
            encode_timestamp_ns(cluster_id).to_vec(),
            None,
        )
        .await
        .unwrap();
}

async fn put_group(endpoint: &str, cluster_id: u64, group: &KeyspaceGroup) {
    let mut client = etcd_client(endpoint).await;
    client
        .put(
            keyspace_group_membership_path(cluster_id, group.id),
            encode_keyspace_group(group).unwrap(),
            Some(PutOptions::new()),
        )
        .await
        .unwrap();
}

async fn delete_group(endpoint: &str, cluster_id: u64, group_id: u32) {
    let mut client = etcd_client(endpoint).await;
    client
        .delete(
            keyspace_group_membership_path(cluster_id, group_id),
            Some(DeleteOptions::new()),
        )
        .await
        .unwrap();
}

async fn timestamp_exists(endpoint: &str, cluster_id: u64, group_id: u32) -> bool {
    let mut client = etcd_client(endpoint).await;
    client
        .get(timestamp_path(cluster_id, group_id), None)
        .await
        .unwrap()
        .kvs()
        .first()
        .is_some()
}

struct RunningServer {
    addr: String,
    shutdown_tx: Option<oneshot::Sender<()>>,
    task: JoinHandle<anyhow::Result<()>>,
}

impl RunningServer {
    async fn start(endpoint: &str, addr: String, name: &str, enable_test_endpoints: bool) -> Self {
        let mut config = Config::default();
        config.name = name.to_string();
        config.backend_endpoints = endpoint.to_string();
        config.listen_addr = addr.clone();
        config.advertise_listen_addr = Some(addr.clone());
        config.lease = 1;
        config.enable_test_endpoints = enable_test_endpoints;
        config.test_fast_timers = true;
        config.tso_save_interval = Duration::from_millis(100);
        config.tso_update_physical_interval = Duration::from_millis(10);

        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let task = tokio::spawn(async move {
            serve_with_shutdown(config, async {
                let _ = shutdown_rx.await;
            })
            .await
        });
        Self {
            addr,
            shutdown_tx: Some(shutdown_tx),
            task,
        }
    }

    fn http_url(&self, path: &str) -> String {
        format!("{}{}", self.addr, path)
    }

    async fn wait_healthy(&self) {
        eventually("server health", Duration::from_secs(10), || async {
            match http_request_result(Method::GET, &self.http_url("/health"), Bytes::new(), None)
                .await
            {
                Ok((status, _)) => status == StatusCode::OK,
                Err(_) => false,
            }
        })
        .await;
    }

    async fn shutdown(mut self) {
        if let Some(shutdown_tx) = self.shutdown_tx.take() {
            let _ = shutdown_tx.send(());
        }
        let result = self.task.await.unwrap();
        assert!(result.is_ok(), "server exited with error: {result:?}");
    }
}

async fn wait_for_primary(addr: &str) {
    eventually("default group primary", Duration::from_secs(10), || async {
        let members = http_get_json(&format!("{addr}/tso/api/v1/keyspace-groups/members")).await;
        members["0"]["is_primary"].as_bool() == Some(true)
    })
    .await;
}

async fn grpc_find_group(
    addr: &str,
    cluster_id: u64,
    keyspace_id: u32,
    mod_revision: u64,
) -> tso_server_rs::proto::tsopb::FindGroupByKeyspaceIdResponse {
    let mut client = TsoClient::connect(addr.to_string()).await.unwrap();
    client
        .find_group_by_keyspace_id(FindGroupByKeyspaceIdRequest {
            header: Some(RequestHeader {
                cluster_id,
                sender_id: 1,
                keyspace_id,
                keyspace_group_id: DEFAULT_KEYSPACE_GROUP_ID,
            }),
            keyspace_id,
            mod_revision,
        })
        .await
        .unwrap()
        .into_inner()
}

async fn grpc_get_min_ts(addr: &str) -> tso_server_rs::proto::tsopb::GetMinTsResponse {
    let mut client = TsoClient::connect(addr.to_string()).await.unwrap();
    client
        .get_min_ts(GetMinTsRequest {
            header: None,
            dc_location: String::new(),
        })
        .await
        .unwrap()
        .into_inner()
}

async fn grpc_tso(
    addr: &str,
    cluster_id: u64,
    keyspace_id: u32,
    keyspace_group_id: u32,
    count: u32,
) -> Result<tso_server_rs::proto::tsopb::TsoResponse, tonic::Status> {
    let mut client = TsoClient::connect(addr.to_string()).await.unwrap();
    let (tx, rx) = mpsc::channel(1);
    tx.send(TsoRequest {
        header: Some(RequestHeader {
            cluster_id,
            sender_id: 1,
            keyspace_id,
            keyspace_group_id,
        }),
        count,
        dc_location: String::new(),
    })
    .await
    .unwrap();
    drop(tx);
    let mut stream = client.tso(ReceiverStream::new(rx)).await?.into_inner();
    stream
        .message()
        .await?
        .ok_or_else(|| tonic::Status::unknown("missing tso response"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_single_server_runtime_paths() {
    let _guard = test_lock().lock().await;
    ensure_logging();

    let backend = EmbeddedEtcd::start();
    let cluster_id = 9527;
    put_cluster_id(&backend.endpoint, cluster_id).await;

    let server = RunningServer::start(&backend.endpoint, alloc_http_addr(), "tso-a", true).await;
    server.wait_healthy().await;
    wait_for_primary(&server.addr).await;

    let status = http_get_json(&server.http_url("/status")).await;
    assert_eq!(status["build_ts"], "None");
    assert_eq!(status["kernel_type"], "Classic");

    let config = http_get_json(&server.http_url("/tso/api/v1/config")).await;
    assert_eq!(config["listen-addr"], server.addr);
    assert_eq!(config["log"]["level"], "info");

    let (metrics_status, metrics_body) = http_request(
        Method::GET,
        &server.http_url("/metrics"),
        Bytes::new(),
        None,
    )
    .await;
    assert_eq!(metrics_status, StatusCode::OK);
    assert!(metrics_body.contains("pd_server_info"));
    assert!(metrics_body.contains("tso_requests_total"));

    let members = http_get_json(&server.http_url("/tso/api/v1/keyspace-groups/members")).await;
    assert_eq!(members["0"]["is_primary"], Value::Bool(true));
    assert_eq!(members["0"]["group"]["id"], Value::from(0_u64));

    let find = grpc_find_group(&server.addr, cluster_id, 0, 0).await;
    assert!(find.header.as_ref().unwrap().error.is_none());
    assert_eq!(find.header.as_ref().unwrap().cluster_id, cluster_id);
    assert_eq!(find.header.as_ref().unwrap().keyspace_group_id, 0);
    assert_eq!(find.keyspace_group.as_ref().unwrap().id, 0);
    assert!(find.keyspace_group.as_ref().unwrap().members[0].is_primary);

    let min_ts = grpc_get_min_ts(&server.addr).await;
    assert!(min_ts.header.as_ref().unwrap().error.is_none());
    assert_eq!(min_ts.keyspace_groups_serving, 1);
    assert_eq!(min_ts.keyspace_groups_total, 1);

    let first = grpc_tso(&server.addr, cluster_id, 0, 0, 2).await.unwrap();
    let first_ts = first.timestamp.unwrap();
    let reset_tso = compose_tso(first_ts.physical + 10, 1);
    let (reset_status, reset_body) = http_request(
        Method::POST,
        &server.http_url("/tso/api/v1/admin/reset-ts"),
        Bytes::from(format!(
            r#"{{"tso":"{reset_tso}","force-use-larger":true}}"#
        )),
        Some("application/json"),
    )
    .await;
    assert_eq!(reset_status, StatusCode::OK, "{reset_body}");

    let after_reset = grpc_tso(&server.addr, cluster_id, 0, 0, 1).await.unwrap();
    let after_reset_ts = after_reset.timestamp.unwrap();
    assert!(compose_tso(after_reset_ts.physical, after_reset_ts.logical) > reset_tso);

    let mismatch = grpc_find_group(&server.addr, cluster_id + 1, 0, 0).await;
    let mismatch_error = mismatch.header.unwrap().error.unwrap();
    assert_eq!(mismatch_error.r#type, 5);
    assert!(mismatch_error.message.contains("mismatch cluster id"));

    let stale = grpc_find_group(&server.addr, cluster_id, 0, u64::MAX).await;
    let stale_error = stale.header.unwrap().error.unwrap();
    assert_eq!(stale_error.r#type, 4);
    assert!(stale_error.message.contains("mod revision is stale"));

    let tso_mismatch = grpc_tso(&server.addr, cluster_id + 1, 0, 0, 1)
        .await
        .unwrap_err();
    assert_eq!(tso_mismatch.code(), Code::FailedPrecondition);

    let invalid_group = grpc_tso(&server.addr, cluster_id, 0, 4096, 1)
        .await
        .unwrap_err();
    assert_eq!(invalid_group.code(), Code::Unknown);
    assert!(invalid_group
        .message()
        .contains("keyspace group id is invalid"));

    let (invalid_reset_status, invalid_reset_body) = http_request(
        Method::POST,
        &server.http_url("/tso/api/v1/debug/test/keyspace-groups/0/reset-ts"),
        Bytes::from_static(
            br#"{"tso":"invalid","ignore-smaller":true,"skip-upper-bound-check":true}"#,
        ),
        Some("application/json"),
    )
    .await;
    assert_eq!(invalid_reset_status, StatusCode::BAD_REQUEST);
    assert_eq!(invalid_reset_body, "invalid tso value");

    let (log_status, log_body) = http_request(
        Method::PUT,
        &server.http_url("/tso/api/v1/admin/log"),
        Bytes::from_static(br#""warn""#),
        Some("application/json"),
    )
    .await;
    assert_eq!(log_status, StatusCode::OK, "{log_body}");

    let (transfer_status, transfer_body) = http_request(
        Method::POST,
        &server.http_url("/tso/api/v1/primary/transfer"),
        Bytes::from_static(br#"{}"#),
        Some("application/json"),
    )
    .await;
    assert_eq!(transfer_status, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(transfer_body.contains("no valid secondary"));

    let (resign_status, resign_body) = http_request(
        Method::POST,
        &server.http_url("/tso/api/v1/debug/test/keyspace-groups/0/resign-primary"),
        Bytes::new(),
        None,
    )
    .await;
    assert_eq!(resign_status, StatusCode::OK, "{resign_body}");
    wait_for_primary(&server.addr).await;

    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_group_watch_and_deleted_group_cleanup() {
    let _guard = test_lock().lock().await;
    ensure_logging();

    let backend = EmbeddedEtcd::start();
    let cluster_id = 9528;
    put_cluster_id(&backend.endpoint, cluster_id).await;

    let local_addr = alloc_http_addr();
    let server = RunningServer::start(&backend.endpoint, local_addr.clone(), "tso-b", true).await;
    server.wait_healthy().await;
    wait_for_primary(&server.addr).await;

    let group_one = KeyspaceGroup {
        id: 1,
        user_kind: "standard".to_string(),
        split_state: None,
        merge_state: None,
        members: vec![KeyspaceGroupMember {
            address: local_addr.clone(),
            priority: 0,
        }],
        keyspaces: vec![10],
    };
    put_group(&backend.endpoint, cluster_id, &group_one).await;
    eventually("group 1 primary", Duration::from_secs(10), || {
        let server = &server;
        async move {
            let members =
                http_get_json(&server.http_url("/tso/api/v1/keyspace-groups/members")).await;
            members["1"]["is_primary"].as_bool() == Some(true)
        }
    })
    .await;

    let routed = grpc_tso(&server.addr, cluster_id, 10, 0, 1).await.unwrap();
    assert_eq!(routed.header.unwrap().keyspace_group_id, 1);
    eventually("group 1 timestamp saved", Duration::from_secs(5), || {
        let backend = &backend;
        async move { timestamp_exists(&backend.endpoint, cluster_id, 1).await }
    })
    .await;

    let stale = grpc_find_group(&server.addr, cluster_id, 10, u64::MAX).await;
    let stale_error = stale.header.unwrap().error.unwrap();
    assert_eq!(stale_error.r#type, 4);

    let remote_addr = "http://127.0.0.1:65530".to_string();
    let remote_group = KeyspaceGroup {
        id: 2,
        user_kind: "standard".to_string(),
        split_state: None,
        merge_state: None,
        members: vec![KeyspaceGroupMember {
            address: remote_addr,
            priority: 0,
        }],
        keyspaces: vec![20],
    };
    put_group(&backend.endpoint, cluster_id, &remote_group).await;
    eventually(
        "remote group watch applied",
        Duration::from_secs(10),
        || {
            let server = &server;
            async move {
                let response = grpc_find_group(&server.addr, cluster_id, 20, 0).await;
                response
                    .header
                    .as_ref()
                    .and_then(|header| header.error.as_ref())
                    .is_some()
            }
        },
    )
    .await;
    let remote = grpc_find_group(&server.addr, cluster_id, 20, 0).await;
    let remote_error = remote.header.unwrap().error.unwrap();
    assert!(remote_error
        .message
        .contains("is not served by this host/pod"));

    let remote_tso = grpc_tso(&server.addr, cluster_id, 20, 0, 1)
        .await
        .unwrap_err();
    assert_eq!(remote_tso.code(), Code::Unknown);

    let (pause_status, _) = http_request(
        Method::PUT,
        &server.http_url("/tso/api/v1/debug/test/watch/keyspace-groups"),
        Bytes::from_static(br#"{"paused":true}"#),
        Some("application/json"),
    )
    .await;
    assert_eq!(pause_status, StatusCode::OK);

    let paused_group = KeyspaceGroup {
        id: 3,
        user_kind: "standard".to_string(),
        split_state: None,
        merge_state: None,
        members: vec![KeyspaceGroupMember {
            address: local_addr.clone(),
            priority: 0,
        }],
        keyspaces: vec![30],
    };
    put_group(&backend.endpoint, cluster_id, &paused_group).await;
    sleep(Duration::from_millis(400)).await;
    let paused_members =
        http_get_json(&server.http_url("/tso/api/v1/keyspace-groups/members")).await;
    assert!(paused_members.get("3").is_none());

    let (resume_status, _) = http_request(
        Method::PUT,
        &server.http_url("/tso/api/v1/debug/test/watch/keyspace-groups"),
        Bytes::from_static(br#"{"paused":false}"#),
        Some("application/json"),
    )
    .await;
    assert_eq!(resume_status, StatusCode::OK);
    put_group(&backend.endpoint, cluster_id, &paused_group).await;
    eventually(
        "group 3 visible after resume",
        Duration::from_secs(10),
        || {
            let server = &server;
            async move {
                let members =
                    http_get_json(&server.http_url("/tso/api/v1/keyspace-groups/members")).await;
                members.get("3").is_some()
            }
        },
    )
    .await;

    delete_group(&backend.endpoint, cluster_id, 1).await;
    eventually(
        "group 1 removed from members",
        Duration::from_secs(10),
        || {
            let server = &server;
            async move {
                let members =
                    http_get_json(&server.http_url("/tso/api/v1/keyspace-groups/members")).await;
                members.get("1").is_none()
            }
        },
    )
    .await;
    eventually("group 1 timestamp removed", Duration::from_secs(10), || {
        let backend = &backend;
        async move { !timestamp_exists(&backend.endpoint, cluster_id, 1).await }
    })
    .await;

    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_transfer_primary_between_two_servers() {
    let _guard = test_lock().lock().await;
    ensure_logging();

    let backend = EmbeddedEtcd::start();
    let cluster_id = 9529;
    put_cluster_id(&backend.endpoint, cluster_id).await;

    let addr_one = alloc_http_addr();
    let addr_two = alloc_http_addr();
    put_group(
        &backend.endpoint,
        cluster_id,
        &KeyspaceGroup {
            id: DEFAULT_KEYSPACE_GROUP_ID,
            user_kind: String::new(),
            split_state: None,
            merge_state: None,
            members: vec![
                KeyspaceGroupMember {
                    address: addr_one.clone(),
                    priority: 1,
                },
                KeyspaceGroupMember {
                    address: addr_two.clone(),
                    priority: 1,
                },
            ],
            keyspaces: vec![0],
        },
    )
    .await;

    let server_one =
        RunningServer::start(&backend.endpoint, addr_one.clone(), "tso-c-1", true).await;
    let server_two =
        RunningServer::start(&backend.endpoint, addr_two.clone(), "tso-c-2", true).await;
    server_one.wait_healthy().await;
    server_two.wait_healthy().await;

    eventually(
        "some server becomes primary",
        Duration::from_secs(10),
        || {
            let server_one = &server_one;
            let server_two = &server_two;
            async move {
                let one =
                    http_get_json(&server_one.http_url("/tso/api/v1/keyspace-groups/members"))
                        .await;
                let two =
                    http_get_json(&server_two.http_url("/tso/api/v1/keyspace-groups/members"))
                        .await;
                one["0"]["is_primary"].as_bool().unwrap_or(false)
                    || two["0"]["is_primary"].as_bool().unwrap_or(false)
            }
        },
    )
    .await;

    let one_primary = http_get_json(&server_one.http_url("/tso/api/v1/keyspace-groups/members"))
        .await["0"]["is_primary"]
        .as_bool()
        .unwrap();
    let (primary, secondary, target_addr) = if one_primary {
        (&server_one, &server_two, addr_two.clone())
    } else {
        (&server_two, &server_one, addr_one.clone())
    };

    let (transfer_status, transfer_body) = http_request(
        Method::POST,
        &primary.http_url("/tso/api/v1/primary/transfer"),
        Bytes::from(format!(r#"{{"new_primary":"{target_addr}"}}"#)),
        Some("application/json"),
    )
    .await;
    assert_eq!(transfer_status, StatusCode::OK, "{transfer_body}");

    eventually("secondary becomes primary", Duration::from_secs(10), || {
        let secondary = secondary;
        async move {
            let members =
                http_get_json(&secondary.http_url("/tso/api/v1/keyspace-groups/members")).await;
            members["0"]["is_primary"].as_bool() == Some(true)
        }
    })
    .await;

    let transferred = grpc_tso(&secondary.addr, cluster_id, 0, 0, 1)
        .await
        .unwrap();
    assert_eq!(transferred.header.unwrap().keyspace_group_id, 0);

    server_one.shutdown().await;
    server_two.shutdown().await;
}
