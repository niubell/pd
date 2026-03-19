//! Phase 2 keyspace-group-aware TSO service implementation.

use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, bail, Context, Result};
use async_trait::async_trait;
use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{HeaderValue, StatusCode, Version};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use bytes::Bytes;
use etcd_client::{
    Client, Compare, CompareOp, EventType, GetOptions, PutOptions, Txn, TxnOp, WatchOptions,
};
use futures::StreamExt;
use http_body_util::{BodyExt, Empty};
use hyper_tls::HttpsConnector;
use hyper_util::client::legacy::{connect::HttpConnector, Client as HyperClient};
use hyper_util::rt::TokioExecutor;
use parking_lot::Mutex as ParkingMutex;
use prometheus::{
    Encoder, Histogram, HistogramOpts, IntCounter, IntGauge, IntGaugeVec, Opts, Registry,
    TextEncoder,
};
use serde::{Deserialize, Serialize};
use tokio::signal;
use tokio::sync::{watch, RwLock};
use tokio::time::{interval, sleep};
use tonic::transport::Server;
use tonic::{Request, Response as TonicResponse, Status};
use tonic_health::server::health_reporter;
use tower::{make::Shared, ServiceExt};
use tracing::{info, warn};

use crate::codec::{
    decode_keyspace_group, decode_participant, decode_registry_entry, decode_timestamp_ns,
    encode_participant, encode_registry_entry, encode_timestamp_ns, equal_base_urls, KeyspaceGroup,
    KeyspaceGroupMember, ServiceRegistryEntry,
};
use crate::config::Config;
use crate::logging;
use crate::oracle::{compose_tso, OracleState};
use crate::path::{
    cluster_id_path, expected_primary_path, keyspace_group_membership_path, primary_path,
    service_registry_path, service_registry_prefix, timestamp_path, DEFAULT_KEYSPACE_GROUP_ID,
};
use crate::proto::pdpb::Timestamp;
use crate::proto::tsopb::tso_server::{Tso, TsoServer};
use crate::proto::tsopb::{
    Error as ProtoError, ErrorType, FindGroupByKeyspaceIdRequest, FindGroupByKeyspaceIdResponse,
    GetMinTsRequest, GetMinTsResponse, KeyspaceGroup as ProtoKeyspaceGroup,
    KeyspaceGroupMember as ProtoKeyspaceGroupMember, Participant, ResponseHeader, TsoRequest,
    TsoResponse,
};

const DEFAULT_USER_KIND: &str = "basic";
const MIN_REQUESTED_GROUP_REVISION: u64 = 1;
const MAX_KEYSPACE_GROUP_COUNT_IN_USE: u32 = 4096;
const DEFAULT_PRIMARY_PRIORITY_CHECK_INTERVAL: Duration = Duration::from_secs(10);
const MERGING_CHECK_INTERVAL: Duration = Duration::from_secs(5);
const GROUP_PATROL_INTERVAL: Duration = Duration::from_secs(60);
const CLUSTER_ID_RETRY_INTERVAL: Duration = Duration::from_millis(500);
const GENERATE_TSO_RETRY_INTERVAL: Duration = Duration::from_millis(200);
const GENERATE_TSO_MAX_RETRY_COUNT: usize = 10;
const KEYSPACE_GROUPS_API_PREFIX: &str = "/pd/api/v2/tso/keyspace-groups";
const GO_BUILD_TS: &str = "None";
const GO_GIT_HASH: &str = "None";
const GO_RELEASE_VERSION: &str = "None";
const GO_KERNEL_TYPE: &str = "Classic";

fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

fn ok_header(cluster_id: u64, keyspace_group_id: u32) -> ResponseHeader {
    ResponseHeader {
        cluster_id,
        error: None,
        keyspace_id: 0,
        keyspace_group_id,
    }
}

fn err_header(
    cluster_id: u64,
    keyspace_group_id: u32,
    kind: ErrorType,
    message: impl Into<String>,
) -> ResponseHeader {
    ResponseHeader {
        cluster_id,
        error: Some(ProtoError {
            r#type: kind as i32,
            message: message.into(),
        }),
        keyspace_id: 0,
        keyspace_group_id,
    }
}

#[derive(Clone)]
struct LeadershipState {
    primary_lease_id: Option<i64>,
    expected_primary_lease_id: Option<i64>,
    leader_value: Option<Vec<u8>>,
    primary_addr: String,
    primary_id: u64,
    serving: bool,
}

impl LeadershipState {
    fn new() -> Self {
        Self {
            primary_lease_id: None,
            expected_primary_lease_id: None,
            leader_value: None,
            primary_addr: String::new(),
            primary_id: 0,
            serving: false,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LeadershipLeaseKind {
    Primary,
    ExpectedPrimary,
}

impl LeadershipLeaseKind {
    fn label(self) -> &'static str {
        match self {
            Self::Primary => "primary",
            Self::ExpectedPrimary => "expected-primary",
        }
    }
}

impl LeadershipState {
    fn tracks_lease(self: &Self, lease_id: i64, lease_kind: LeadershipLeaseKind) -> bool {
        match lease_kind {
            LeadershipLeaseKind::Primary => self.primary_lease_id == Some(lease_id),
            LeadershipLeaseKind::ExpectedPrimary => {
                self.expected_primary_lease_id == Some(lease_id)
            }
        }
    }
}

#[derive(Default)]
struct TestControls {
    pause_group_watch: AtomicBool,
}

#[derive(Clone)]
struct RoutingCatalog {
    mod_revision: u64,
    groups: BTreeMap<u32, KeyspaceGroup>,
    keyspace_lookup: BTreeMap<u32, u32>,
}

impl Default for RoutingCatalog {
    fn default() -> Self {
        Self {
            mod_revision: MIN_REQUESTED_GROUP_REVISION,
            groups: BTreeMap::new(),
            keyspace_lookup: BTreeMap::new(),
        }
    }
}

#[derive(Clone)]
struct TsoNodeCatalog {
    mod_revision: u64,
    entries: BTreeMap<String, ServiceRegistryEntry>,
}

impl Default for TsoNodeCatalog {
    fn default() -> Self {
        Self {
            mod_revision: MIN_REQUESTED_GROUP_REVISION,
            entries: BTreeMap::new(),
        }
    }
}

#[derive(Clone)]
struct ResolvedGroup {
    group_id: u32,
    group: KeyspaceGroup,
}

#[derive(Debug)]
enum RouteError {
    InvalidGroupId(u32),
    KeyspaceNotAssigned(u32),
}

impl RoutingCatalog {
    fn from_snapshot(
        mut groups: BTreeMap<u32, KeyspaceGroup>,
        mod_revision: u64,
        local_addr: &str,
    ) -> Self {
        if let Some(default_group) = groups.remove(&DEFAULT_KEYSPACE_GROUP_ID) {
            groups.insert(
                DEFAULT_KEYSPACE_GROUP_ID,
                normalize_group(default_group, local_addr),
            );
        } else {
            groups.insert(
                DEFAULT_KEYSPACE_GROUP_ID,
                synthesize_default_group(local_addr),
            );
        }

        let mut keyspace_lookup = BTreeMap::new();
        for (group_id, group) in &groups {
            for keyspace_id in &group.keyspaces {
                keyspace_lookup.insert(*keyspace_id, *group_id);
            }
        }

        Self {
            mod_revision: mod_revision.max(MIN_REQUESTED_GROUP_REVISION),
            groups,
            keyspace_lookup,
        }
    }

    fn group(&self, group_id: u32) -> Option<&KeyspaceGroup> {
        self.groups.get(&group_id)
    }

    fn local_group_ids(&self, local_addr: &str) -> Vec<u32> {
        self.groups
            .iter()
            .filter_map(|(group_id, group)| {
                is_assigned_to_me(group, local_addr).then_some(*group_id)
            })
            .collect()
    }

    fn find_group_by_keyspace(&self, keyspace_id: u32) -> Result<ResolvedGroup, RouteError> {
        if let Some(group_id) = self.keyspace_lookup.get(&keyspace_id) {
            if let Some(group) = self.groups.get(group_id) {
                return Ok(ResolvedGroup {
                    group_id: *group_id,
                    group: group.clone(),
                });
            }
        }
        let Some(default_group) = self.groups.get(&DEFAULT_KEYSPACE_GROUP_ID) else {
            return Err(RouteError::KeyspaceNotAssigned(keyspace_id));
        };
        Ok(ResolvedGroup {
            group_id: DEFAULT_KEYSPACE_GROUP_ID,
            group: default_group.clone(),
        })
    }

    fn resolve_tso_request(
        &self,
        keyspace_id: u32,
        requested_group_id: u32,
    ) -> Result<ResolvedGroup, RouteError> {
        if requested_group_id >= MAX_KEYSPACE_GROUP_COUNT_IN_USE {
            return Err(RouteError::InvalidGroupId(requested_group_id));
        }
        if let Some(group) = self.groups.get(&requested_group_id) {
            if group.keyspaces.binary_search(&keyspace_id).is_ok() {
                return Ok(ResolvedGroup {
                    group_id: requested_group_id,
                    group: group.clone(),
                });
            }
        }
        if let Some(group_id) = self.keyspace_lookup.get(&keyspace_id) {
            if let Some(group) = self.groups.get(group_id) {
                return Ok(ResolvedGroup {
                    group_id: *group_id,
                    group: group.clone(),
                });
            }
        }
        if requested_group_id == DEFAULT_KEYSPACE_GROUP_ID {
            if let Some(default_group) = self.groups.get(&DEFAULT_KEYSPACE_GROUP_ID) {
                return Ok(ResolvedGroup {
                    group_id: DEFAULT_KEYSPACE_GROUP_ID,
                    group: default_group.clone(),
                });
            }
        }
        Err(RouteError::KeyspaceNotAssigned(keyspace_id))
    }
}

impl TsoNodeCatalog {
    fn from_snapshot(entries: BTreeMap<String, ServiceRegistryEntry>, mod_revision: u64) -> Self {
        Self {
            mod_revision: mod_revision.max(MIN_REQUESTED_GROUP_REVISION),
            entries,
        }
    }

    fn insert(&mut self, entry: ServiceRegistryEntry, mod_revision: u64) {
        self.mod_revision = self.mod_revision.max(mod_revision);
        self.entries.insert(entry.service_addr.clone(), entry);
    }

    fn remove(&mut self, service_addr: &str, mod_revision: u64) {
        self.mod_revision = self.mod_revision.max(mod_revision);
        self.entries.remove(service_addr);
    }

    fn resolve_service_addr(&self, addr_or_name: &str) -> Option<String> {
        self.entries.values().find_map(|entry| {
            (entry.name == addr_or_name || equal_base_urls(&entry.service_addr, addr_or_name))
                .then_some(entry.service_addr.clone())
        })
    }

    fn is_alive(&self, addr: &str) -> bool {
        self.entries
            .values()
            .any(|entry| equal_base_urls(&entry.service_addr, addr))
    }
}

fn synthesize_default_group(local_addr: &str) -> KeyspaceGroup {
    KeyspaceGroup {
        id: DEFAULT_KEYSPACE_GROUP_ID,
        user_kind: DEFAULT_USER_KIND.to_string(),
        split_state: None,
        merge_state: None,
        members: vec![KeyspaceGroupMember {
            address: local_addr.to_string(),
            priority: 0,
        }],
        keyspaces: vec![0],
    }
}

fn normalize_group(mut group: KeyspaceGroup, local_addr: &str) -> KeyspaceGroup {
    group.keyspaces.sort_unstable();
    group.keyspaces.dedup();
    if group.id == DEFAULT_KEYSPACE_GROUP_ID {
        if group.members.is_empty() {
            group.members = vec![KeyspaceGroupMember {
                address: local_addr.to_string(),
                priority: 0,
            }];
        }
        if group.keyspaces.binary_search(&0).is_err() {
            group.keyspaces.insert(0, 0);
        }
        if group.user_kind.is_empty() {
            group.user_kind = DEFAULT_USER_KIND.to_string();
        }
        return group;
    }
    group.keyspaces.retain(|keyspace_id| *keyspace_id != 0);
    group
}

fn is_assigned_to_me(group: &KeyspaceGroup, local_addr: &str) -> bool {
    group.members.is_empty()
        || group
            .members
            .iter()
            .any(|member| equal_base_urls(&member.address, local_addr))
}

fn group_not_served_error(group_id: u32) -> String {
    format!(
        "[PD:tso:ErrGetAllocator]get allocator failed, requested keyspace group with id {group_id} is not served by this host/pod"
    )
}

fn keyspace_not_assigned_error(keyspace_id: u32) -> String {
    format!(
        "[PD:tso:ErrKeyspaceNotAssigned]the keyspace {keyspace_id} isn't assigned to any keyspace group"
    )
}

fn invalid_group_id_error(group_id: u32) -> String {
    format!(
        "[PD:tso:ErrKeyspaceGroupIDInvalid]the keyspace group id is invalid, {group_id} shouldn't >= {MAX_KEYSPACE_GROUP_COUNT_IN_USE}"
    )
}

fn keyspace_group_mod_revision_stale_error() -> &'static str {
    "[PD:keyspace:ErrKeyspaceGroupModRevisionStale]keyspace group mod revision is stale"
}

fn group_is_merging_error(group_id: u32) -> String {
    format!("[PD:tso:ErrKeyspaceGroupIsMerging]the keyspace group {group_id} is merging")
}

fn is_uninitialized_timestamp_error(error: &anyhow::Error) -> bool {
    error
        .to_string()
        .contains("timestamp in memory has not been initialized")
}

fn is_split_target(group: &KeyspaceGroup) -> bool {
    group
        .split_state
        .as_ref()
        .is_some_and(|state| state.split_source != group.id)
}

fn split_source_id(group: &KeyspaceGroup) -> Option<u32> {
    group.split_state.as_ref().map(|state| state.split_source)
}

fn is_merge_target(group: &KeyspaceGroup) -> bool {
    group
        .merge_state
        .as_ref()
        .is_some_and(|state| !state.merge_list.contains(&group.id))
}

fn merge_source_still_in_use(groups: &BTreeMap<u32, KeyspaceGroup>, group_id: u32) -> bool {
    groups.values().any(|group| {
        group
            .merge_state
            .as_ref()
            .is_some_and(|state| state.merge_list.contains(&group_id))
    })
}

fn compare_timestamps(left: &Timestamp, right: &Timestamp) -> std::cmp::Ordering {
    left.physical
        .cmp(&right.physical)
        .then(left.logical.cmp(&right.logical))
}

fn split_target_reset_tso(split_source: &Timestamp, split_target: &Timestamp) -> Option<u64> {
    (compare_timestamps(split_source, split_target) == std::cmp::Ordering::Greater)
        .then_some(compose_tso(split_source.physical + 1, split_source.logical))
}

fn merged_target_reset_tso(persisted_timestamps_ns: &[u64]) -> Option<u64> {
    persisted_timestamps_ns
        .iter()
        .copied()
        .max()
        .map(|timestamp_ns| compose_tso((timestamp_ns / 1_000_000) as i64, 1))
}

fn registry_key_service_addr(prefix: &str, key: &str) -> Result<String> {
    key.strip_prefix(prefix)
        .map(ToOwned::to_owned)
        .ok_or_else(|| anyhow!("invalid service registry key {key}"))
}

fn pick_transfer_target(
    nodes: &TsoNodeCatalog,
    group: &KeyspaceGroup,
    local_addr: &str,
    new_primary: Option<&str>,
) -> Option<String> {
    if let Some(requested) = new_primary {
        let target = nodes.resolve_service_addr(requested)?;
        return group
            .members
            .iter()
            .any(|member| equal_base_urls(&member.address, &target))
            .then_some(target);
    }

    nodes.entries.values().find_map(|entry| {
        (!equal_base_urls(&entry.service_addr, local_addr)
            && group
                .members
                .iter()
                .any(|member| equal_base_urls(&member.address, &entry.service_addr)))
        .then_some(entry.service_addr.clone())
    })
}

fn pick_priority_rebalance_target(
    nodes: &TsoNodeCatalog,
    group: &KeyspaceGroup,
    local_addr: &str,
) -> Option<String> {
    let local_priority = group
        .members
        .iter()
        .find(|member| equal_base_urls(&member.address, local_addr))?
        .priority;

    group
        .members
        .iter()
        .filter(|member| {
            member.priority > local_priority
                && !equal_base_urls(&member.address, local_addr)
                && nodes.is_alive(&member.address)
        })
        .max_by_key(|member| member.priority)
        .and_then(|member| nodes.resolve_service_addr(&member.address))
}

type PdHttpClient = HyperClient<HttpsConnector<HttpConnector>, Empty<Bytes>>;

struct Metrics {
    registry: Registry,
    _server_info: IntGaugeVec,
    tso_requests_total: IntCounter,
    tso_generation_errors_total: IntCounter,
    tso_serving: IntGauge,
    tso_logical: IntGauge,
    tso_physical_ms: IntGauge,
    tso_handle_duration: Histogram,
}

impl Metrics {
    fn new(start_timestamp: i64) -> Result<Self> {
        let registry = Registry::new();
        let server_info = IntGaugeVec::new(
            Opts::new(
                "pd_server_info",
                "Indicate the pd server info, and the value is the start timestamp (s).",
            ),
            &["version", "hash"],
        )?;
        server_info
            .with_label_values(&[GO_RELEASE_VERSION, GO_GIT_HASH])
            .set(start_timestamp);
        let tso_requests_total =
            IntCounter::new("tso_requests_total", "Total number of TSO requests")?;
        let tso_generation_errors_total = IntCounter::new(
            "tso_generation_errors_total",
            "Total number of TSO generation errors",
        )?;
        let tso_serving = IntGauge::new("tso_serving", "Whether the current server is serving")?;
        let tso_logical = IntGauge::new("tso_logical", "Current logical part")?;
        let tso_physical_ms = IntGauge::new("tso_physical_ms", "Current physical milliseconds")?;
        let tso_handle_duration = Histogram::with_opts(HistogramOpts::new(
            "tso_handle_duration_seconds",
            "TSO request handling duration in seconds",
        ))?;
        registry.register(Box::new(server_info.clone()))?;
        registry.register(Box::new(tso_requests_total.clone()))?;
        registry.register(Box::new(tso_generation_errors_total.clone()))?;
        registry.register(Box::new(tso_serving.clone()))?;
        registry.register(Box::new(tso_logical.clone()))?;
        registry.register(Box::new(tso_physical_ms.clone()))?;
        registry.register(Box::new(tso_handle_duration.clone()))?;
        Ok(Self {
            registry,
            _server_info: server_info,
            tso_requests_total,
            tso_generation_errors_total,
            tso_serving,
            tso_logical,
            tso_physical_ms,
            tso_handle_duration,
        })
    }

    fn render(&self) -> Result<String> {
        let encoder = TextEncoder::new();
        let mut body = Vec::new();
        encoder.encode(&self.registry.gather(), &mut body)?;
        Ok(String::from_utf8(body)?)
    }
}

#[async_trait]
trait TimestampStore: Send + Sync {
    async fn load_timestamp_ns(&self, group_id: u32) -> Result<Option<u64>>;
    async fn save_timestamp_ns(
        &self,
        group_id: u32,
        ts_ns: u64,
        primary_key: &str,
        leader_value: &[u8],
    ) -> Result<()>;
    async fn delete_timestamp_ns(&self, group_id: u32) -> Result<()>;
}

#[derive(Clone)]
struct EtcdStore {
    client: Client,
    cluster_id: u64,
}

impl EtcdStore {
    fn new(client: Client, cluster_id: u64) -> Self {
        Self { client, cluster_id }
    }

    async fn get_one(&self, key: &str) -> Result<Option<(Vec<u8>, i64, i64)>> {
        let mut client = self.client.clone();
        let response = client.get(key, None).await?;
        let kv = response
            .kvs()
            .first()
            .map(|kv| (kv.value().to_vec(), kv.mod_revision(), kv.create_revision()));
        Ok(kv)
    }
}

#[async_trait]
impl TimestampStore for EtcdStore {
    async fn load_timestamp_ns(&self, group_id: u32) -> Result<Option<u64>> {
        let key = timestamp_path(self.cluster_id, group_id);
        let Some((value, _, _)) = self.get_one(&key).await? else {
            return Ok(None);
        };
        Ok(Some(decode_timestamp_ns(&value)?))
    }

    async fn save_timestamp_ns(
        &self,
        group_id: u32,
        ts_ns: u64,
        primary_key: &str,
        leader_value: &[u8],
    ) -> Result<()> {
        let timestamp_key = timestamp_path(self.cluster_id, group_id);
        let previous = self.get_one(&timestamp_key).await?;
        if let Some((value, _, _)) = &previous {
            let previous_ns = decode_timestamp_ns(value)?;
            if ts_ns <= previous_ns {
                bail!("saving timestamp {ts_ns} is less than or equal to previous {previous_ns}");
            }
        }
        let mut compares = vec![Compare::value(
            primary_key,
            CompareOp::Equal,
            leader_value.to_vec(),
        )];
        if let Some((value, _, _)) = previous {
            compares.push(Compare::value(
                timestamp_key.clone(),
                CompareOp::Equal,
                value,
            ));
        } else {
            compares.push(Compare::create_revision(
                timestamp_key.clone(),
                CompareOp::Equal,
                0,
            ));
        }
        let txn = Txn::new().when(compares).and_then(vec![TxnOp::put(
            timestamp_key,
            encode_timestamp_ns(ts_ns).to_vec(),
            None,
        )]);
        let mut client = self.client.clone();
        let response = client.txn(txn).await?;
        if !response.succeeded() {
            bail!("etcd transaction conflict while saving timestamp");
        }
        Ok(())
    }

    async fn delete_timestamp_ns(&self, group_id: u32) -> Result<()> {
        let timestamp_key = timestamp_path(self.cluster_id, group_id);
        let mut client = self.client.clone();
        client.delete(timestamp_key, None).await?;
        Ok(())
    }
}

#[derive(Clone)]
struct ManagedGroup {
    cluster_id: u64,
    group_id: u32,
    app: Weak<AppState>,
    participant: Participant,
    config: Arc<RwLock<Config>>,
    etcd: Client,
    store: Arc<dyn TimestampStore>,
    oracle: Arc<ParkingMutex<OracleState>>,
    leadership: Arc<ParkingMutex<LeadershipState>>,
    metrics: Arc<Metrics>,
    request_synced: Arc<AtomicBool>,
    shutdown: watch::Sender<bool>,
}

enum PrimaryObservation {
    Missing,
    Other(u64),
    ServingSelf(u64),
    ServingSelfWithoutExpected,
    StaleSelf,
}

impl ManagedGroup {
    fn new(
        cluster_id: u64,
        group_id: u32,
        app: Weak<AppState>,
        advertise_addr: &str,
        config: Arc<RwLock<Config>>,
        etcd: Client,
        metrics: Arc<Metrics>,
    ) -> Arc<Self> {
        let unique_name = format!("{advertise_addr}-{group_id:05}");
        let participant = Participant {
            name: unique_name.clone(),
            id: participant_id(&unique_name),
            listen_urls: vec![advertise_addr.to_string()],
        };
        let (shutdown, _) = watch::channel(false);
        Arc::new(Self {
            cluster_id,
            group_id,
            app,
            participant,
            config,
            etcd: etcd.clone(),
            store: Arc::new(EtcdStore::new(etcd, cluster_id)),
            oracle: Arc::new(ParkingMutex::new(OracleState::default())),
            leadership: Arc::new(ParkingMutex::new(LeadershipState::new())),
            metrics,
            request_synced: Arc::new(AtomicBool::new(false)),
            shutdown,
        })
    }

    fn start(self: &Arc<Self>) {
        let election = Arc::clone(self);
        tokio::spawn(async move { election.election_loop().await });
        let allocator = Arc::clone(self);
        tokio::spawn(async move { allocator.allocator_loop().await });
    }

    async fn close(self: &Arc<Self>) {
        let _ = self.shutdown.send(true);
        if let Err(error) = self.resign_primary().await {
            warn!(
                "failed to resign keyspace-group primary {} during close: {error:#}",
                self.group_id
            );
        }
    }

    fn group_id(&self) -> u32 {
        self.group_id
    }

    fn is_shutdown(&self) -> bool {
        *self.shutdown.borrow()
    }

    fn participant(&self) -> Participant {
        self.participant.clone()
    }

    fn tracks_lease(&self, lease_id: i64, lease_kind: LeadershipLeaseKind) -> bool {
        self.leadership.lock().tracks_lease(lease_id, lease_kind)
    }

    fn is_serving(&self) -> bool {
        self.leadership.lock().serving
    }

    fn is_primary_elected(&self) -> bool {
        !self.leadership.lock().primary_addr.is_empty()
    }

    fn primary_addr_cached(&self) -> String {
        self.leadership.lock().primary_addr.clone()
    }

    async fn primary_addr_for_response(&self) -> String {
        let cached = self.primary_addr_cached();
        if !cached.is_empty() {
            return cached;
        }

        let primary_key = primary_path(self.cluster_id, self.group_id);
        let observed = match self.store_key_value(&primary_key).await {
            Ok(value) => value,
            Err(error) => {
                warn!(
                    "failed to load keyspace-group primary {} for response: {error:#}",
                    self.group_id
                );
                return String::new();
            }
        };
        let Some((value, _)) = observed else {
            return String::new();
        };
        let participant = match decode_participant(&value) {
            Ok(participant) => participant,
            Err(error) => {
                warn!(
                    "failed to decode keyspace-group primary {} for response: {error:#}",
                    self.group_id
                );
                return String::new();
            }
        };
        let serving = self.is_serving() && participant.id == self.participant.id;
        self.update_primary_cache(&participant, serving);
        participant.listen_urls.first().cloned().unwrap_or_default()
    }

    fn primary_id(&self) -> u64 {
        self.leadership.lock().primary_id
    }

    fn clear_primary_cache(&self) {
        let mut leadership = self.leadership.lock();
        if leadership.primary_lease_id.is_some() {
            return;
        }
        leadership.primary_addr.clear();
        leadership.primary_id = 0;
        leadership.serving = false;
        self.metrics.tso_serving.set(0);
    }

    fn update_primary_cache(&self, participant: &Participant, serving: bool) {
        let mut leadership = self.leadership.lock();
        leadership.primary_id = participant.id;
        leadership.primary_addr = participant.listen_urls.first().cloned().unwrap_or_default();
        leadership.serving = serving;
    }

    async fn current_config(&self) -> Config {
        self.config.read().await.clone()
    }

    async fn election_retry_delay(&self) {
        let config = self.current_config().await;
        let jitter_span_ms = if fast_timers_enabled(&config) {
            50
        } else {
            200
        };
        let jitter_ms =
            ((self.participant.id ^ u64::from(self.group_id)) % jitter_span_ms.max(1)) as u64;
        sleep(Duration::from_millis(200 + jitter_ms)).await;
    }

    async fn initial_election_delay(&self) {
        if self.group_id == DEFAULT_KEYSPACE_GROUP_ID {
            return;
        }
        let config = self.current_config().await;
        let spread_ms = if fast_timers_enabled(&config) {
            1_000
        } else {
            250
        };
        let delay_ms =
            ((self.participant.id.wrapping_mul(31)) ^ u64::from(self.group_id)) % spread_ms;
        if delay_ms > 0 {
            sleep(Duration::from_millis(delay_ms)).await;
        }
    }

    async fn campaign_ready(&self) -> bool {
        let Some(app) = self.app.upgrade() else {
            return true;
        };
        let group = { app.routing.read().await.group(self.group_id).cloned() };
        let Some(group) = group else {
            return true;
        };
        let Some(split_source) = split_source_id(&group) else {
            return true;
        };
        if split_source == self.group_id || !is_split_target(&group) {
            return true;
        }
        app.local_handle(split_source)
            .await
            .is_some_and(|handle| handle.is_serving())
    }

    async fn election_loop(self: Arc<Self>) {
        self.initial_election_delay().await;
        loop {
            if self.is_shutdown() {
                return;
            }
            let observation = match self.observe_primary().await {
                Ok(observation) => observation,
                Err(error) => {
                    warn!(
                        "failed to observe keyspace-group primary {}: {error:#}",
                        self.group_id
                    );
                    self.election_retry_delay().await;
                    continue;
                }
            };

            let step = match observation {
                PrimaryObservation::Missing => match self.campaign_primary().await {
                    Ok(Some(expected_revision)) => self
                        .wait_for_primary_term_end(expected_revision)
                        .await
                        .map_err(|error| {
                            anyhow!(
                                "failed while serving keyspace-group primary {}: {error:#}",
                                self.group_id
                            )
                        }),
                    Ok(None) => {
                        self.election_retry_delay().await;
                        continue;
                    }
                    Err(error) => Err(anyhow!(
                        "failed to campaign keyspace-group primary {}: {error:#}",
                        self.group_id
                    )),
                },
                PrimaryObservation::Other(revision) => self
                    .wait_for_primary_change(revision)
                    .await
                    .map_err(|error| {
                        anyhow!(
                            "failed while watching keyspace-group primary {}: {error:#}",
                            self.group_id
                        )
                    }),
                PrimaryObservation::ServingSelf(revision) => self
                    .wait_for_primary_term_end(revision)
                    .await
                    .map_err(|error| {
                        anyhow!(
                            "failed while serving keyspace-group primary {}: {error:#}",
                            self.group_id
                        )
                    }),
                PrimaryObservation::ServingSelfWithoutExpected => self
                    .resign_primary()
                    .await
                    .map_err(|error| {
                        anyhow!(
                            "failed to resign keyspace-group primary {} after losing expected-primary state: {error:#}",
                            self.group_id
                        )
                    }),
                PrimaryObservation::StaleSelf => {
                    self.delete_stale_primary().await.map_err(|error| {
                        anyhow!(
                            "failed to clear stale keyspace-group primary {}: {error:#}",
                            self.group_id
                        )
                    })
                }
            };

            if let Err(error) = step {
                warn!("{error:#}");
                self.election_retry_delay().await;
            }
            if *self.shutdown.subscribe().borrow() {
                return;
            }
        }
    }

    async fn observe_primary(&self) -> Result<PrimaryObservation> {
        let primary_key = primary_path(self.cluster_id, self.group_id);
        let Some((value, revision)) = self.store_key_value(&primary_key).await? else {
            self.clear_primary_cache();
            return Ok(PrimaryObservation::Missing);
        };

        let participant = decode_participant(&value)?;
        let serving = self.is_serving() && participant.id == self.participant.id;
        self.update_primary_cache(&participant, serving);
        if participant.id != self.participant.id {
            return Ok(PrimaryObservation::Other(revision + 1));
        }
        if serving {
            let expected_key = expected_primary_path(self.cluster_id, self.group_id);
            let Some((_, expected_revision)) = self.store_key_value(&expected_key).await? else {
                return Ok(PrimaryObservation::ServingSelfWithoutExpected);
            };
            return Ok(PrimaryObservation::ServingSelf(expected_revision + 1));
        }
        Ok(PrimaryObservation::StaleSelf)
    }

    async fn wait_for_primary_change(&self, revision: u64) -> Result<()> {
        if self.is_shutdown() {
            return Ok(());
        }
        let primary_key = primary_path(self.cluster_id, self.group_id);
        let mut client = self.etcd.clone();
        let (_, mut stream) = client
            .watch(
                primary_key.clone(),
                Some(WatchOptions::new().with_start_revision(revision as i64)),
            )
            .await?;
        let mut shutdown = self.shutdown.subscribe();
        loop {
            tokio::select! {
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        return Ok(());
                    }
                }
                message = stream.message() => {
                    match message {
                        Ok(Some(response)) => {
                            if response.canceled() || response.compact_revision() > 0 {
                                bail!(
                                    "primary watch canceled for keyspace group {}: {}",
                                    self.group_id,
                                    response.cancel_reason()
                                );
                            }
                            if !response.events().is_empty() {
                                return Ok(());
                            }
                        }
                        Ok(None) => return Ok(()),
                        Err(error) => return Err(error.into()),
                    }
                }
            }
        }
    }

    async fn wait_for_primary_term_end(&self, revision: u64) -> Result<()> {
        if self.is_shutdown() {
            if self.is_primary_elected() {
                self.resign_primary().await?;
            }
            return Ok(());
        }
        let expected_key = expected_primary_path(self.cluster_id, self.group_id);
        let mut client = self.etcd.clone();
        let (_, mut stream) = client
            .watch(
                expected_key.clone(),
                Some(WatchOptions::new().with_start_revision(revision as i64)),
            )
            .await?;
        let mut ticker = interval(Duration::from_millis(200));
        let mut shutdown = self.shutdown.subscribe();
        loop {
            tokio::select! {
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        if self.is_primary_elected() {
                            self.resign_primary().await?;
                        }
                        return Ok(());
                    }
                }
                _ = ticker.tick() => {
                    if !self.is_serving() {
                        return Ok(());
                    }
                    if !self.campaign_ready().await {
                        self.resign_primary().await?;
                        return Ok(());
                    }
                }
                message = stream.message() => {
                    match message {
                        Ok(Some(response)) => {
                            if response.canceled() || response.compact_revision() > 0 {
                                bail!(
                                    "expected-primary watch canceled for keyspace group {}: {}",
                                    self.group_id,
                                    response.cancel_reason()
                                );
                            }
                            if !response.events().is_empty() {
                                if self.is_serving() {
                                    self.resign_primary().await?;
                                }
                                return Ok(());
                            }
                        }
                        Ok(None) => return Ok(()),
                        Err(error) => return Err(error.into()),
                    }
                }
            }
        }
    }

    async fn allocator_loop(self: Arc<Self>) {
        let interval_ms = self
            .current_config()
            .await
            .tso_update_physical_interval
            .as_millis()
            .max(1) as u64;
        let mut ticker = interval(Duration::from_millis(interval_ms));
        let mut shutdown = self.shutdown.subscribe();
        loop {
            tokio::select! {
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        return;
                    }
                }
                _ = ticker.tick() => {
                    if !self.is_serving() {
                        continue;
                    }
                    if let Err(error) = self.update_timestamp().await {
                        warn!("failed to update timestamp window for keyspace group {}: {error:#}", self.group_id);
                        self.metrics.tso_generation_errors_total.inc();
                        if let Err(resign_error) = self.resign_primary().await {
                            warn!(
                                "failed to resign keyspace-group primary {} after update error: {resign_error:#}",
                                self.group_id
                            );
                        }
                    }
                }
            }
        }
    }

    async fn store_key_value(&self, key: &str) -> Result<Option<(Vec<u8>, u64)>> {
        let mut etcd = self.etcd.clone();
        let response = etcd.get(key, None).await?;
        Ok(response
            .kvs()
            .first()
            .map(|kv| (kv.value().to_vec(), kv.mod_revision() as u64)))
    }

    async fn delete_stale_primary(&self) -> Result<()> {
        let primary_key = primary_path(self.cluster_id, self.group_id);
        let mut etcd = self.etcd.clone();
        let _ = etcd.delete(primary_key, None).await?;
        self.clear_primary_cache();
        Ok(())
    }

    async fn campaign_primary(self: &Arc<Self>) -> Result<Option<u64>> {
        if self.is_shutdown() {
            return Ok(None);
        }
        let config = self.current_config().await;
        let expected_key = expected_primary_path(self.cluster_id, self.group_id);
        if let Some((value, _)) = self.store_key_value(&expected_key).await? {
            let expected = String::from_utf8(value).context("invalid expected-primary value")?;
            if !expected.is_empty() && !equal_base_urls(&expected, config.advertise_listen_addr()) {
                return Ok(None);
            }
        }

        if !self.campaign_ready().await {
            return Ok(None);
        }

        let primary_key = primary_path(self.cluster_id, self.group_id);
        let primary_lease = {
            let mut etcd = self.etcd.clone();
            etcd.lease_grant(config.lease, None).await?.id()
        };
        let leader_value = encode_participant(&self.participant);
        let success = {
            let mut etcd = self.etcd.clone();
            let response = etcd
                .txn(
                    Txn::new()
                        .when(vec![Compare::create_revision(
                            primary_key.clone(),
                            CompareOp::Equal,
                            0,
                        )])
                        .and_then(vec![TxnOp::put(
                            primary_key,
                            leader_value.clone(),
                            Some(PutOptions::new().with_lease(primary_lease)),
                        )]),
                )
                .await?;
            response.succeeded()
        };
        if !success {
            let mut etcd = self.etcd.clone();
            let _ = etcd.lease_revoke(primary_lease).await;
            return Ok(None);
        }

        {
            let mut leadership = self.leadership.lock();
            leadership.primary_lease_id = Some(primary_lease);
            leadership.leader_value = Some(leader_value);
            leadership.primary_addr = config.advertise_listen_addr().to_string();
            leadership.primary_id = self.participant.id;
        }
        self.spawn_lease_keepalive(primary_lease, LeadershipLeaseKind::Primary);
        if let Err(error) = self.initialize(false).await {
            if let Err(resign_error) = self.resign_primary().await {
                warn!(
                    "failed to resign keyspace-group primary {} after initialization error: {resign_error:#}",
                    self.group_id
                );
            }
            return Err(error);
        }

        let expected_setup = async {
            let expected_lease = {
                let mut etcd = self.etcd.clone();
                etcd.lease_grant(config.lease, None).await?.id()
            };
            let expected_revision = {
                let mut etcd = self.etcd.clone();
                let response = etcd
                    .put(
                        expected_key,
                        config.advertise_listen_addr().as_bytes().to_vec(),
                        Some(PutOptions::new().with_lease(expected_lease)),
                    )
                    .await?;
                response
                    .header()
                    .map(|header| header.revision() as u64 + 1)
                    .unwrap_or(MIN_REQUESTED_GROUP_REVISION)
            };
            {
                let mut leadership = self.leadership.lock();
                leadership.expected_primary_lease_id = Some(expected_lease);
                leadership.serving = true;
            }
            self.metrics.tso_serving.set(1);
            self.spawn_lease_keepalive(expected_lease, LeadershipLeaseKind::ExpectedPrimary);
            Result::<u64>::Ok(expected_revision)
        }
        .await;

        let expected_revision = match expected_setup {
            Ok(expected_revision) => expected_revision,
            Err(error) => {
                if let Err(resign_error) = self.resign_primary().await {
                    warn!(
                        "failed to resign keyspace-group primary {} after expected-primary setup error: {resign_error:#}",
                        self.group_id
                    );
                }
                return Err(error);
            }
        };

        Ok(Some(expected_revision))
    }

    fn spawn_lease_keepalive(self: &Arc<Self>, lease_id: i64, lease_kind: LeadershipLeaseKind) {
        let this = Arc::clone(self);
        tokio::spawn(async move {
            let keepalive = async {
                let lease_seconds = this.current_config().await.lease.max(1) as u64;
                let interval_duration =
                    Duration::from_millis(((lease_seconds * 1000) / 3).max(1));
                let mut ticker = interval(interval_duration);
                let mut shutdown = this.shutdown.subscribe();
                if *shutdown.borrow() {
                    return Result::<()>::Ok(());
                }
                ticker.tick().await;
                if *shutdown.borrow() {
                    return Result::<()>::Ok(());
                }
                let mut etcd = this.etcd.clone();
                let (mut keeper, mut stream) = match etcd.lease_keep_alive(lease_id).await {
                    Ok(pair) => pair,
                    Err(_error) if !this.tracks_lease(lease_id, lease_kind) => {
                        return Result::<()>::Ok(());
                    }
                    Err(error) => return Err(error.into()),
                };
                match keeper.keep_alive().await {
                    Ok(()) => {}
                    Err(_error) if !this.tracks_lease(lease_id, lease_kind) => {
                        return Result::<()>::Ok(());
                    }
                    Err(error) => return Err(error.into()),
                }
                loop {
                    if *shutdown.borrow() {
                        break;
                    }
                    tokio::select! {
                        _ = shutdown.changed() => {
                            if *shutdown.borrow() {
                                break;
                            }
                        }
                        _ = ticker.tick() => {
                            keeper.keep_alive().await?;
                        }
                        message = stream.message() => {
                            match message? {
                                Some(response) if response.ttl() > 0 => {}
                                Some(_) if !this.tracks_lease(lease_id, lease_kind) => {
                                    return Result::<()>::Ok(());
                                }
                                Some(response) => {
                                    bail!(
                                        "{} lease keepalive received non-positive ttl {} for keyspace group {}",
                                        lease_kind.label(),
                                        response.ttl(),
                                        this.group_id
                                    );
                                }
                                None => break,
                            }
                        }
                    }
                }
                Result::<()>::Ok(())
            }
            .await;
            if let Err(error) = keepalive {
                if this.tracks_lease(lease_id, lease_kind) {
                    warn!(
                        "{} lease keepalive stopped for keyspace group {}: {error:#}",
                        lease_kind.label(),
                        this.group_id
                    );
                }
            }
            if let Err(error) = this.resign_primary().await {
                warn!(
                    "failed to resign keyspace-group primary {} after {} lease error: {error:#}",
                    this.group_id,
                    lease_kind.label()
                );
            }
        });
    }

    async fn resign_primary(&self) -> Result<()> {
        let (primary_lease_id, expected_primary_lease_id) = {
            let mut leadership = self.leadership.lock();
            let primary_lease_id = leadership.primary_lease_id.take();
            let expected_primary_lease_id = leadership.expected_primary_lease_id.take();
            leadership.leader_value = None;
            leadership.primary_addr.clear();
            leadership.primary_id = 0;
            leadership.serving = false;
            (primary_lease_id, expected_primary_lease_id)
        };

        self.metrics.tso_serving.set(0);
        self.oracle.lock().clear();
        self.request_synced.store(false, Ordering::Release);

        if let Some(lease_id) = expected_primary_lease_id {
            let mut etcd = self.etcd.clone();
            let _ = etcd.lease_revoke(lease_id).await;
        }
        if let Some(lease_id) = primary_lease_id {
            let mut etcd = self.etcd.clone();
            let _ = etcd.lease_revoke(lease_id).await;
        }
        Ok(())
    }

    async fn initialize(&self, force_resync: bool) -> Result<()> {
        if !force_resync && self.oracle.lock().is_initialized() {
            return Ok(());
        }
        let config = self.current_config().await;
        let persisted = self.store.load_timestamp_ns(self.group_id).await?;
        let save_ns = {
            let mut oracle = self.oracle.lock();
            oracle.sync_timestamp(now_millis(), persisted, config.tso_save_interval)?
        };
        self.persist_timestamp(save_ns).await?;
        Ok(())
    }

    async fn persist_timestamp(&self, save_ns: u64) -> Result<()> {
        let primary_key = primary_path(self.cluster_id, self.group_id);
        let leader_value = {
            let leadership = self.leadership.lock();
            leadership
                .leader_value
                .clone()
                .ok_or_else(|| anyhow!("not primary"))?
        };
        self.store
            .save_timestamp_ns(self.group_id, save_ns, &primary_key, &leader_value)
            .await
    }

    async fn update_timestamp(&self) -> Result<()> {
        let config = self.current_config().await;
        let maybe_save = {
            let mut oracle = self.oracle.lock();
            oracle.update_timestamp(
                now_millis(),
                config.tso_update_physical_interval,
                config.tso_save_interval,
            )?
        };
        if let Some(save_ns) = maybe_save {
            self.persist_timestamp(save_ns).await?;
        }
        if let Some(current) = self.oracle.lock().current() {
            self.metrics.tso_physical_ms.set(current.physical);
            self.metrics.tso_logical.set(current.logical);
        }
        Ok(())
    }

    async fn generate_tso_for_request(&self, count: u32) -> Result<Timestamp> {
        let force_resync = !self.request_synced.swap(true, Ordering::AcqRel);
        self.generate_tso(count, force_resync).await
    }

    async fn generate_tso_for_min_ts(&self, count: u32) -> Result<Timestamp> {
        self.generate_tso(count, false).await
    }

    async fn generate_tso(&self, count: u32, force_resync: bool) -> Result<Timestamp> {
        let mut force_resync = force_resync;
        for _ in 0..GENERATE_TSO_MAX_RETRY_COUNT {
            if !self.is_serving() {
                bail!(group_not_served_error(self.group_id));
            }
            self.initialize(force_resync).await?;
            force_resync = false;

            let start = std::time::Instant::now();
            let timestamp = {
                let mut oracle = self.oracle.lock();
                oracle.generate(count)
            };
            match timestamp {
                Ok(timestamp) => {
                    self.metrics
                        .tso_handle_duration
                        .observe(start.elapsed().as_secs_f64());
                    self.metrics.tso_requests_total.inc();
                    self.metrics.tso_physical_ms.set(timestamp.physical);
                    self.metrics.tso_logical.set(timestamp.logical);
                    return Ok(timestamp);
                }
                Err(error) if is_uninitialized_timestamp_error(&error) && self.is_serving() => {
                    sleep(GENERATE_TSO_RETRY_INTERVAL).await;
                }
                Err(error) if is_uninitialized_timestamp_error(&error) => {
                    bail!(group_not_served_error(self.group_id));
                }
                Err(error) => return Err(error),
            }
        }
        bail!("generate tso maximum number of retries exceeded")
    }

    async fn reset_tso(
        &self,
        tso: u64,
        ignore_smaller: bool,
        skip_upper_bound_check: bool,
    ) -> Result<()> {
        if !self.is_serving() {
            bail!("not serving");
        }
        self.initialize(false).await?;
        let config = self.current_config().await;
        let maybe_save = {
            let mut oracle = self.oracle.lock();
            oracle.reset(
                tso,
                ignore_smaller,
                skip_upper_bound_check,
                config.tso_save_interval,
                config.max_reset_ts_gap,
            )?
        };
        if let Some(save_ns) = maybe_save {
            self.persist_timestamp(save_ns).await?;
        }
        Ok(())
    }

    async fn set_expected_primary(self: &Arc<Self>, target: String) -> Result<()> {
        let config = self.current_config().await;
        let previous_expected_lease = {
            let mut leadership = self.leadership.lock();
            if !leadership.serving {
                bail!("current lease is nil, please check leadership");
            }
            leadership
                .expected_primary_lease_id
                .take()
                .ok_or_else(|| anyhow!("current lease is nil, please check leadership"))?
        };
        {
            let mut etcd = self.etcd.clone();
            let _ = etcd.lease_revoke(previous_expected_lease).await;
        }
        let expected_key = expected_primary_path(self.cluster_id, self.group_id);
        let new_lease = {
            let mut etcd = self.etcd.clone();
            etcd.lease_grant(config.lease, None).await?.id()
        };
        {
            let mut etcd = self.etcd.clone();
            etcd.put(
                expected_key,
                target.as_bytes().to_vec(),
                Some(PutOptions::new().with_lease(new_lease)),
            )
            .await?;
        }
        Ok(())
    }
}

/// Shared process state for the keyspace-group-aware service.
pub struct AppState {
    config: Arc<RwLock<Config>>,
    cluster_id: u64,
    etcd: Client,
    pd_http_client: PdHttpClient,
    routing: Arc<RwLock<RoutingCatalog>>,
    tso_nodes: Arc<RwLock<TsoNodeCatalog>>,
    groups: Arc<RwLock<BTreeMap<u32, Arc<ManagedGroup>>>>,
    deleted_groups: Arc<RwLock<BTreeSet<u32>>>,
    finishing_splits: Arc<ParkingMutex<BTreeSet<u32>>>,
    finishing_merges: Arc<ParkingMutex<BTreeSet<u32>>>,
    metrics: Arc<Metrics>,
    service_register_lease: Arc<ParkingMutex<Option<i64>>>,
    shutdown: watch::Sender<bool>,
    test_controls: Arc<TestControls>,
    start_timestamp: i64,
}

impl AppState {
    async fn new(config: Config) -> Result<Arc<Self>> {
        let mut etcd = Client::connect(config.backend_endpoint_list(), None).await?;
        let cluster_id = load_cluster_id(&mut etcd).await?;
        let pd_http_client = HyperClient::builder(TokioExecutor::new())
            .build::<_, Empty<Bytes>>(HttpsConnector::new());
        let start_timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64;
        let (shutdown, _) = watch::channel(false);
        let state = Arc::new(Self {
            config: Arc::new(RwLock::new(config)),
            cluster_id,
            etcd,
            pd_http_client,
            routing: Arc::new(RwLock::new(RoutingCatalog::default())),
            tso_nodes: Arc::new(RwLock::new(TsoNodeCatalog::default())),
            groups: Arc::new(RwLock::new(BTreeMap::new())),
            deleted_groups: Arc::new(RwLock::new(BTreeSet::new())),
            finishing_splits: Arc::new(ParkingMutex::new(BTreeSet::new())),
            finishing_merges: Arc::new(ParkingMutex::new(BTreeSet::new())),
            metrics: Arc::new(Metrics::new(start_timestamp)?),
            service_register_lease: Arc::new(ParkingMutex::new(None)),
            shutdown,
            test_controls: Arc::new(TestControls::default()),
            start_timestamp,
        });
        state.reload_group_catalog().await?;
        state.reload_tso_node_catalog().await?;
        Ok(state)
    }

    fn cluster_id(&self) -> u64 {
        self.cluster_id
    }

    async fn current_config(&self) -> Config {
        self.config.read().await.clone()
    }

    async fn close(self: &Arc<Self>) {
        let _ = self.shutdown.send(true);
        let handles: Vec<_> = self.groups.read().await.values().cloned().collect();
        for handle in handles {
            handle.close().await;
        }

        let lease_id = self.service_register_lease.lock().take();
        if let Some(lease_id) = lease_id {
            let mut etcd = self.etcd.clone();
            if let Err(error) = etcd.lease_revoke(lease_id).await {
                warn!("failed to revoke service lease {lease_id}: {error:#}");
            }
        }
    }

    async fn advertise_addr(&self) -> String {
        self.current_config()
            .await
            .advertise_listen_addr()
            .to_string()
    }

    fn subscribe_shutdown(&self) -> watch::Receiver<bool> {
        self.shutdown.subscribe()
    }

    fn tracks_service_lease(&self, lease_id: i64) -> bool {
        *self.service_register_lease.lock() == Some(lease_id)
    }

    async fn loop_interval(&self, default: Duration, fast: Duration) -> Duration {
        if fast_timers_enabled(&self.current_config().await) {
            fast
        } else {
            default
        }
    }

    async fn register_service(self: &Arc<Self>) -> Result<()> {
        let config = self.current_config().await;
        let lease_id = {
            let mut etcd = self.etcd.clone();
            etcd.lease_grant(config.lease, None).await?.id()
        };
        let entry = ServiceRegistryEntry {
            name: config.name.clone(),
            service_addr: config.advertise_listen_addr().to_string(),
            version: env!("CARGO_PKG_VERSION").to_string(),
            git_hash: "unknown".to_string(),
            deploy_path: std::env::current_exe()
                .ok()
                .and_then(|path| path.parent().map(|parent| parent.display().to_string()))
                .unwrap_or_default(),
            start_timestamp: self.start_timestamp,
        };
        let key = service_registry_path(self.cluster_id, config.advertise_listen_addr());
        {
            let mut etcd = self.etcd.clone();
            etcd.put(
                key,
                encode_registry_entry(&entry)?,
                Some(PutOptions::new().with_lease(lease_id)),
            )
            .await?;
        }
        {
            let mut nodes = self.tso_nodes.write().await;
            nodes.insert(entry.clone(), MIN_REQUESTED_GROUP_REVISION);
        }
        *self.service_register_lease.lock() = Some(lease_id);
        self.spawn_service_keepalive(lease_id);
        Ok(())
    }

    fn spawn_service_keepalive(self: &Arc<Self>, lease_id: i64) {
        let state = Arc::clone(self);
        tokio::spawn(async move {
            let keepalive = async {
                let lease_seconds = state.current_config().await.lease.max(1) as u64;
                let interval_duration = Duration::from_millis(((lease_seconds * 1000) / 3).max(1));
                let mut ticker = interval(interval_duration);
                let mut shutdown = state.subscribe_shutdown();
                if *shutdown.borrow() {
                    return Result::<()>::Ok(());
                }
                ticker.tick().await;
                if *shutdown.borrow() || !state.tracks_service_lease(lease_id) {
                    return Result::<()>::Ok(());
                }
                let mut etcd = state.etcd.clone();
                let (mut keeper, mut stream) = match etcd.lease_keep_alive(lease_id).await {
                    Ok(pair) => pair,
                    Err(_error) if *shutdown.borrow() || !state.tracks_service_lease(lease_id) => {
                        return Result::<()>::Ok(());
                    }
                    Err(error) => return Err(error.into()),
                };
                match keeper.keep_alive().await {
                    Ok(()) => {}
                    Err(_error) if *shutdown.borrow() || !state.tracks_service_lease(lease_id) => {
                        return Result::<()>::Ok(());
                    }
                    Err(error) => return Err(error.into()),
                }
                loop {
                    tokio::select! {
                        _ = shutdown.changed() => {
                            if *shutdown.borrow() {
                                break;
                            }
                        }
                        _ = ticker.tick() => {
                            match keeper.keep_alive().await {
                                Ok(()) => {}
                                Err(_error)
                                    if *shutdown.borrow()
                                        || !state.tracks_service_lease(lease_id) =>
                                {
                                    return Result::<()>::Ok(());
                                }
                                Err(error) => return Err(error.into()),
                            }
                        }
                        message = stream.message() => {
                            match message? {
                                Some(response) if response.ttl() > 0 => {}
                                Some(_)
                                    if *shutdown.borrow()
                                        || !state.tracks_service_lease(lease_id) =>
                                {
                                    return Result::<()>::Ok(());
                                }
                                Some(response) => {
                                    bail!(
                                        "service lease keepalive received non-positive ttl {}",
                                        response.ttl()
                                    );
                                }
                                None => break,
                            }
                        }
                    }
                }
                Result::<()>::Ok(())
            }
            .await;
            if let Err(error) = keepalive {
                if !state.tracks_service_lease(lease_id) {
                    return;
                }
                warn!("service registry keepalive stopped: {error:#}");
            }
        });
    }

    async fn load_group_snapshot(&self) -> Result<(BTreeMap<u32, KeyspaceGroup>, u64)> {
        let prefix = keyspace_group_membership_path(self.cluster_id, DEFAULT_KEYSPACE_GROUP_ID);
        let prefix = prefix.trim_end_matches("00000");
        let mut etcd = self.etcd.clone();
        let response = etcd
            .get(prefix, Some(GetOptions::new().with_prefix()))
            .await?;
        let mut groups = BTreeMap::new();
        for kv in response.kvs() {
            let key = kv.key_str()?;
            let group_id = key
                .rsplit('/')
                .next()
                .ok_or_else(|| anyhow!("invalid keyspace-group membership key {key}"))?
                .parse::<u32>()
                .with_context(|| format!("invalid keyspace-group membership key {key}"))?;
            groups.insert(group_id, decode_keyspace_group(kv.value())?);
        }
        let revision = response
            .header()
            .map(|header| header.revision() as u64)
            .unwrap_or(MIN_REQUESTED_GROUP_REVISION);
        Ok((groups, revision))
    }

    async fn load_tso_node_snapshot(
        &self,
    ) -> Result<(BTreeMap<String, ServiceRegistryEntry>, u64)> {
        let prefix = service_registry_prefix(self.cluster_id);
        let mut etcd = self.etcd.clone();
        let response = etcd
            .get(prefix.clone(), Some(GetOptions::new().with_prefix()))
            .await?;
        let mut entries = BTreeMap::new();
        for kv in response.kvs() {
            let entry = decode_registry_entry(kv.value())?;
            entries.insert(entry.service_addr.clone(), entry);
        }
        let revision = response
            .header()
            .map(|header| header.revision() as u64)
            .unwrap_or(MIN_REQUESTED_GROUP_REVISION);
        Ok((entries, revision))
    }

    async fn reload_group_catalog(self: &Arc<Self>) -> Result<u64> {
        let (groups, revision) = self.load_group_snapshot().await?;
        self.apply_group_snapshot(groups, revision).await?;
        Ok(revision)
    }

    async fn reload_tso_node_catalog(&self) -> Result<u64> {
        let (entries, revision) = self.load_tso_node_snapshot().await?;
        *self.tso_nodes.write().await = TsoNodeCatalog::from_snapshot(entries, revision);
        Ok(revision)
    }

    async fn apply_group_snapshot(
        self: &Arc<Self>,
        groups: BTreeMap<u32, KeyspaceGroup>,
        revision: u64,
    ) -> Result<()> {
        let local_addr = self.advertise_addr().await;
        let next_catalog = RoutingCatalog::from_snapshot(groups, revision, &local_addr);
        let previous_catalog = self.routing.read().await.clone();
        let desired_ids = next_catalog.local_group_ids(&local_addr);
        let desired_ids_set: BTreeSet<u32> = desired_ids.iter().copied().collect();
        let mut removed_handles = Vec::new();
        let mut handles = self.groups.write().await;
        let existing_ids: Vec<u32> = handles.keys().copied().collect();

        for group_id in existing_ids {
            if !desired_ids_set.contains(&group_id) {
                if let Some(handle) = handles.remove(&group_id) {
                    removed_handles.push(handle);
                }
            }
        }

        let removed_groups: Vec<u32> = previous_catalog
            .groups
            .keys()
            .copied()
            .filter(|group_id| {
                *group_id != DEFAULT_KEYSPACE_GROUP_ID
                    && !next_catalog.groups.contains_key(group_id)
            })
            .collect();
        if !removed_groups.is_empty() {
            let mut deleted_groups = self.deleted_groups.write().await;
            for group_id in removed_groups {
                deleted_groups.insert(group_id);
            }
        }

        for group_id in desired_ids {
            if handles.contains_key(&group_id) {
                continue;
            }
            let handle = ManagedGroup::new(
                self.cluster_id,
                group_id,
                Arc::downgrade(self),
                &local_addr,
                Arc::clone(&self.config),
                self.etcd.clone(),
                Arc::clone(&self.metrics),
            );
            handle.start();
            handles.insert(group_id, handle);
        }
        drop(handles);

        for handle in removed_handles {
            handle.close().await;
        }

        *self.routing.write().await = next_catalog;
        Ok(())
    }

    async fn group_watch_loop(self: Arc<Self>) {
        let prefix = keyspace_group_membership_path(self.cluster_id, DEFAULT_KEYSPACE_GROUP_ID);
        let prefix = prefix.trim_end_matches("00000").to_string();
        let mut shutdown = self.subscribe_shutdown();
        loop {
            if *shutdown.borrow() {
                return;
            }
            let revision = match self.reload_group_catalog().await {
                Ok(revision) => revision + 1,
                Err(error) => {
                    warn!("failed to reload keyspace-group catalog: {error:#}");
                    tokio::select! {
                        _ = sleep(Duration::from_secs(1)) => {}
                        _ = shutdown.changed() => {
                            if *shutdown.borrow() {
                                return;
                            }
                        }
                    }
                    continue;
                }
            };

            let mut client = self.etcd.clone();
            let watch = client
                .watch(
                    prefix.clone(),
                    Some(
                        WatchOptions::new()
                            .with_prefix()
                            .with_start_revision(revision as i64),
                    ),
                )
                .await;
            let (_, mut stream) = match watch {
                Ok(result) => result,
                Err(error) => {
                    warn!("failed to start keyspace-group watch stream: {error:#}");
                    tokio::select! {
                        _ = sleep(Duration::from_secs(1)) => {}
                        _ = shutdown.changed() => {
                            if *shutdown.borrow() {
                                return;
                            }
                        }
                    }
                    continue;
                }
            };

            loop {
                tokio::select! {
                    _ = shutdown.changed() => {
                        if *shutdown.borrow() {
                            return;
                        }
                    }
                    message = stream.message() => {
                        match message {
                            Ok(Some(response)) => {
                                if response.canceled() {
                                    warn!(
                                        "keyspace-group watch canceled: {}",
                                        response.cancel_reason()
                                    );
                                    break;
                                }
                                if !response.events().is_empty() {
                                    if self.test_controls.pause_group_watch.load(Ordering::Acquire) {
                                        continue;
                                    }
                                    break;
                                }
                            }
                            Ok(None) => break,
                            Err(error) => {
                                warn!("keyspace-group watch failed: {error:#}");
                                break;
                            }
                        }
                    }
                }
            }
        }
    }

    async fn registry_watch_loop(self: Arc<Self>) {
        let prefix = service_registry_prefix(self.cluster_id);
        let mut shutdown = self.subscribe_shutdown();
        loop {
            if *shutdown.borrow() {
                return;
            }
            let revision = match self.reload_tso_node_catalog().await {
                Ok(revision) => revision + 1,
                Err(error) => {
                    warn!("failed to reload tso registry catalog: {error:#}");
                    tokio::select! {
                        _ = sleep(Duration::from_secs(1)) => {}
                        _ = shutdown.changed() => {
                            if *shutdown.borrow() {
                                return;
                            }
                        }
                    }
                    continue;
                }
            };

            let mut client = self.etcd.clone();
            let watch = client
                .watch(
                    prefix.clone(),
                    Some(
                        WatchOptions::new()
                            .with_prefix()
                            .with_start_revision(revision as i64),
                    ),
                )
                .await;
            let (_, mut stream) = match watch {
                Ok(result) => result,
                Err(error) => {
                    warn!("failed to start tso registry watch stream: {error:#}");
                    tokio::select! {
                        _ = sleep(Duration::from_secs(1)) => {}
                        _ = shutdown.changed() => {
                            if *shutdown.borrow() {
                                return;
                            }
                        }
                    }
                    continue;
                }
            };

            loop {
                tokio::select! {
                    _ = shutdown.changed() => {
                        if *shutdown.borrow() {
                            return;
                        }
                    }
                    message = stream.message() => {
                        match message {
                            Ok(Some(response)) => {
                                if response.canceled() || response.compact_revision() > 0 {
                                    warn!("tso registry watch canceled: {}", response.cancel_reason());
                                    break;
                                }

                                let mut nodes = self.tso_nodes.write().await;
                                let apply_result: Result<()> = (|| {
                                    for event in response.events() {
                                        let Some(kv) = event.kv() else {
                                            continue;
                                        };
                                        let mod_revision = kv.mod_revision() as u64;
                                        match event.event_type() {
                                            EventType::Put => {
                                                let entry = decode_registry_entry(kv.value())?;
                                                nodes.insert(entry, mod_revision);
                                            }
                                            EventType::Delete => {
                                                let key = kv.key_str()?;
                                                let service_addr = registry_key_service_addr(&prefix, key)?;
                                                nodes.remove(&service_addr, mod_revision);
                                            }
                                        }
                                    }
                                    Ok(())
                                })();
                                if let Err(error) = apply_result {
                                    warn!("failed to apply tso registry watch event: {error:#}");
                                    break;
                                }
                            }
                            Ok(None) => break,
                            Err(error) => {
                                warn!("tso registry watch failed: {error:#}");
                                break;
                            }
                        }
                    }
                }
            }
        }
    }

    async fn primary_priority_check_loop(self: Arc<Self>) {
        let interval_duration = self
            .loop_interval(
                DEFAULT_PRIMARY_PRIORITY_CHECK_INTERVAL,
                Duration::from_millis(200),
            )
            .await;
        let mut ticker = interval(interval_duration);
        let mut shutdown = self.subscribe_shutdown();
        // Align with Go's time.Ticker, which waits a full interval before the first tick.
        ticker.tick().await;
        let mut next_index = 0_usize;
        loop {
            tokio::select! {
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        return;
                    }
                }
                _ = ticker.tick() => {}
            }

            let handles: Vec<Arc<ManagedGroup>> =
                self.groups.read().await.values().cloned().collect();
            if handles.is_empty() {
                continue;
            }
            if next_index >= handles.len() {
                next_index = 0;
            }

            let handle = Arc::clone(&handles[next_index]);
            next_index = (next_index + 1) % handles.len();
            if !handle.is_serving() {
                continue;
            }

            let local_addr = self.advertise_addr().await;
            let group = { self.routing.read().await.group(handle.group_id()).cloned() };
            let Some(group) = group else {
                continue;
            };
            if group.split_state.is_some() || group.merge_state.is_some() {
                continue;
            }

            let target = {
                let nodes = self.tso_nodes.read().await;
                pick_priority_rebalance_target(&nodes, &group, &local_addr)
            };
            let Some(target) = target else {
                continue;
            };

            info!(
                "priority rebalance moves primary for keyspace group {} to {}",
                handle.group_id(),
                target
            );
            if let Err(error) = handle.set_expected_primary(target).await {
                warn!(
                    "failed to transfer primary for keyspace group {} during priority rebalance: {error:#}",
                    handle.group_id()
                );
            }
        }
    }

    async fn primary_exists(&self, group_id: u32) -> Result<bool> {
        Ok(self
            .store_key_value(&primary_path(self.cluster_id, group_id))
            .await?
            .is_some())
    }

    async fn store_key_value(&self, key: &str) -> Result<Option<Vec<u8>>> {
        let mut etcd = self.etcd.clone();
        let response = etcd.get(key, None).await?;
        Ok(response.kvs().first().map(|kv| kv.value().to_vec()))
    }

    async fn load_persisted_timestamp_ns(&self, group_id: u32) -> Result<Option<u64>> {
        let key = timestamp_path(self.cluster_id, group_id);
        let Some(value) = self.store_key_value(&key).await? else {
            return Ok(None);
        };
        Ok(Some(decode_timestamp_ns(&value)?))
    }

    async fn delete_persisted_timestamp_ns(&self, group_id: u32) -> Result<()> {
        let store = EtcdStore::new(self.etcd.clone(), self.cluster_id);
        store.delete_timestamp_ns(group_id).await
    }

    async fn merge_source_still_in_use(&self, group_id: u32) -> bool {
        merge_source_still_in_use(&self.routing.read().await.groups, group_id)
    }

    async fn pd_delete(&self, endpoint: &str, path: &str) -> Result<StatusCode> {
        let uri: http::Uri = format!("{}{}", endpoint.trim_end_matches('/'), path)
            .parse()
            .with_context(|| format!("invalid PD callback url {}{}", endpoint, path))?;
        let request = http::Request::builder()
            .method(http::Method::DELETE)
            .uri(uri)
            .body(Empty::<Bytes>::new())?;
        let response = self.pd_http_client.request(request).await?;
        let status = response.status();
        let _ = response.into_body().collect().await;
        Ok(status)
    }

    async fn pd_delete_keyspace_group_state(&self, group_id: u32, state: &str) -> Result<()> {
        let path = format!("{KEYSPACE_GROUPS_API_PREFIX}/{group_id}/{state}");
        let endpoints = self.current_config().await.backend_endpoint_list();
        let mut last_error = None;
        for endpoint in endpoints {
            match self.pd_delete(&endpoint, &path).await {
                Ok(StatusCode::OK) => return Ok(()),
                Ok(status) => {
                    last_error = Some(anyhow!(
                        "failed to finish {state} keyspace group {group_id}, status code {status}"
                    ));
                }
                Err(error) => {
                    last_error = Some(error);
                }
            }
        }
        Err(last_error.unwrap_or_else(|| anyhow!("no backend endpoints configured")))
    }

    fn begin_group_transition(guard: &ParkingMutex<BTreeSet<u32>>, group_id: u32) -> bool {
        let mut guard = guard.lock();
        if guard.contains(&group_id) {
            return false;
        }
        guard.insert(group_id);
        true
    }

    fn finish_group_transition(guard: &ParkingMutex<BTreeSet<u32>>, group_id: u32) {
        guard.lock().remove(&group_id);
    }

    async fn finish_split_keyspace_group(self: &Arc<Self>, group_id: u32) -> Result<()> {
        let group = { self.routing.read().await.group(group_id).cloned() };
        let Some(group) = group else {
            return Ok(());
        };
        if !is_split_target(&group) {
            return Ok(());
        }
        if !Self::begin_group_transition(&self.finishing_splits, group_id) {
            return Ok(());
        }
        let result = self.pd_delete_keyspace_group_state(group_id, "split").await;
        Self::finish_group_transition(&self.finishing_splits, group_id);
        result?;
        self.reload_group_catalog().await?;
        Ok(())
    }

    async fn finish_merge_keyspace_group(self: &Arc<Self>, group_id: u32) -> Result<()> {
        let group = { self.routing.read().await.group(group_id).cloned() };
        let Some(group) = group else {
            return Ok(());
        };
        if !is_merge_target(&group) {
            return Ok(());
        }
        if !Self::begin_group_transition(&self.finishing_merges, group_id) {
            return Ok(());
        }
        let result = self.pd_delete_keyspace_group_state(group_id, "merge").await;
        Self::finish_group_transition(&self.finishing_merges, group_id);
        result?;
        self.reload_group_catalog().await?;
        Ok(())
    }

    async fn reconcile_split_target(self: &Arc<Self>, group_id: u32) -> Result<()> {
        let group = { self.routing.read().await.group(group_id).cloned() };
        let Some(group) = group else {
            bail!("keyspace group {group_id} is missing");
        };
        if !is_split_target(&group) {
            return Ok(());
        }
        let split_source = split_source_id(&group)
            .ok_or_else(|| anyhow!("keyspace group {group_id} is missing split source"))?;
        let split_target_handle = self
            .local_handle(group_id)
            .await
            .ok_or_else(|| anyhow!(group_not_served_error(group_id)))?;
        let split_source_handle = self
            .local_handle(split_source)
            .await
            .ok_or_else(|| anyhow!("keyspace group {split_source} is not initialized"))?;

        let split_target_ts = split_target_handle.generate_tso_for_min_ts(1).await?;
        let split_source_ts = split_source_handle.generate_tso_for_min_ts(1).await?;
        if let Some(reset_tso) = split_target_reset_tso(&split_source_ts, &split_target_ts) {
            split_target_handle.reset_tso(reset_tso, true, true).await?;
        }
        self.finish_split_keyspace_group(group_id).await
    }

    async fn reconcile_merge_target(self: &Arc<Self>, group_id: u32) -> Result<()> {
        let group = { self.routing.read().await.group(group_id).cloned() };
        let Some(group) = group else {
            return Ok(());
        };
        if !is_merge_target(&group) {
            return Ok(());
        }
        let Some(handle) = self.local_handle(group_id).await else {
            return Ok(());
        };
        if !handle.is_serving() {
            return Ok(());
        }
        let merge_list = group
            .merge_state
            .as_ref()
            .map(|state| state.merge_list.clone())
            .unwrap_or_default();
        for merge_source in &merge_list {
            if self.primary_exists(*merge_source).await? {
                return Ok(());
            }
        }

        let mut persisted = Vec::with_capacity(merge_list.len());
        for merge_source in merge_list {
            if let Some(timestamp_ns) = self.load_persisted_timestamp_ns(merge_source).await? {
                persisted.push(timestamp_ns);
            }
        }
        if let Some(reset_tso) = merged_target_reset_tso(&persisted) {
            handle.reset_tso(reset_tso, true, true).await?;
        }
        self.finish_merge_keyspace_group(group_id).await
    }

    async fn merge_check_loop(self: Arc<Self>) {
        let interval_duration = MERGING_CHECK_INTERVAL;
        let mut ticker = interval(interval_duration);
        let mut shutdown = self.subscribe_shutdown();
        // Align with Go's time.Ticker, which waits a full interval before the first tick.
        ticker.tick().await;
        loop {
            tokio::select! {
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        return;
                    }
                }
                _ = ticker.tick() => {}
            }
            let merge_targets: Vec<u32> = self
                .routing
                .read()
                .await
                .groups
                .iter()
                .filter_map(|(group_id, group)| is_merge_target(group).then_some(*group_id))
                .collect();
            for group_id in merge_targets {
                if let Err(error) = self.reconcile_merge_target(group_id).await {
                    warn!("failed to reconcile merge target {group_id}: {error:#}");
                }
            }
        }
    }

    async fn group_split_patrol_loop(self: Arc<Self>) {
        let interval_duration = self
            .loop_interval(GROUP_PATROL_INTERVAL, Duration::from_secs(3))
            .await;
        let mut ticker = interval(interval_duration);
        let mut shutdown = self.subscribe_shutdown();
        // Align with Go's time.Ticker, which waits a full interval before the first tick.
        ticker.tick().await;
        loop {
            tokio::select! {
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        return;
                    }
                }
                _ = ticker.tick() => {}
            }
            let groups: Vec<KeyspaceGroup> =
                self.routing.read().await.groups.values().cloned().collect();
            for group in groups {
                if !is_split_target(&group) {
                    continue;
                }
                let Some(handle) = self.local_handle(group.id).await else {
                    continue;
                };
                if !handle.is_serving() {
                    continue;
                }
                let Some(&keyspace_id) = group.keyspaces.first() else {
                    warn!(
                        "abnormal keyspace group {} with empty keyspace list",
                        group.id
                    );
                    continue;
                };
                match self.route_tso_request(keyspace_id, group.id).await {
                    Ok(handle) => {
                        if let Err(error) = handle.generate_tso_for_request(1).await {
                            warn!(
                                "failed to request tso for splitting keyspace group {}: {error:#}",
                                group.id
                            );
                        }
                    }
                    Err(error) => {
                        warn!(
                            "failed to prepare splitting keyspace group {} during patrol: {error}",
                            group.id
                        );
                    }
                }
            }
        }
    }

    async fn deleted_group_cleaner_loop(self: Arc<Self>) {
        let interval_duration = self
            .loop_interval(GROUP_PATROL_INTERVAL, Duration::from_millis(200))
            .await;
        let mut ticker = interval(interval_duration);
        let mut shutdown = self.subscribe_shutdown();
        // Align with Go's time.Ticker, which waits a full interval before the first tick.
        ticker.tick().await;
        loop {
            tokio::select! {
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        return;
                    }
                }
                _ = ticker.tick() => {}
            }
            let deleted_groups: Vec<u32> =
                self.deleted_groups.read().await.iter().copied().collect();
            for group_id in deleted_groups {
                if group_id == DEFAULT_KEYSPACE_GROUP_ID {
                    continue;
                }
                let still_exists = { self.routing.read().await.group(group_id).is_some() };
                if still_exists || self.local_handle(group_id).await.is_some() {
                    continue;
                }
                if self.merge_source_still_in_use(group_id).await {
                    continue;
                }
                match self.delete_persisted_timestamp_ns(group_id).await {
                    Ok(()) => {
                        self.deleted_groups.write().await.remove(&group_id);
                    }
                    Err(error) => {
                        warn!(
                            "failed to delete keyspace group timestamp for {group_id}: {error:#}"
                        );
                    }
                }
            }
        }
    }

    async fn local_handle(&self, group_id: u32) -> Option<Arc<ManagedGroup>> {
        self.groups.read().await.get(&group_id).cloned()
    }

    async fn route_tso_request(
        self: &Arc<Self>,
        keyspace_id: u32,
        requested_group_id: u32,
    ) -> Result<Arc<ManagedGroup>, Status> {
        let resolved = {
            let catalog = self.routing.read().await;
            catalog.resolve_tso_request(keyspace_id, requested_group_id)
        };
        let resolved = match resolved {
            Ok(resolved) => resolved,
            Err(RouteError::InvalidGroupId(group_id)) => {
                return Err(Status::unknown(invalid_group_id_error(group_id)));
            }
            Err(RouteError::KeyspaceNotAssigned(keyspace_id)) => {
                return Err(Status::unknown(keyspace_not_assigned_error(keyspace_id)));
            }
        };
        if is_split_target(&resolved.group) {
            self.reconcile_split_target(resolved.group_id)
                .await
                .map_err(|error| Status::unknown(error.to_string()))?;
        }
        if resolved.group.merge_state.is_some() {
            return Err(Status::unknown(group_is_merging_error(resolved.group_id)));
        }
        self.local_handle(resolved.group_id)
            .await
            .ok_or_else(|| Status::unknown(group_not_served_error(resolved.group_id)))
    }

    async fn find_group_by_keyspace_id(
        self: &Arc<Self>,
        request: &FindGroupByKeyspaceIdRequest,
    ) -> FindGroupByKeyspaceIdResponse {
        if let Some(header) = &request.header {
            if header.cluster_id != self.cluster_id {
                return FindGroupByKeyspaceIdResponse {
                    header: Some(err_header(
                        self.cluster_id,
                        DEFAULT_KEYSPACE_GROUP_ID,
                        ErrorType::ClusterMismatched,
                        format!(
                            "mismatch cluster id, expected {}, got {}",
                            self.cluster_id, header.cluster_id
                        ),
                    )),
                    keyspace_group: None,
                    mod_revision: self.routing.read().await.mod_revision,
                };
            }
        }

        let catalog = self.routing.read().await.clone();
        if request.mod_revision > catalog.mod_revision {
            return FindGroupByKeyspaceIdResponse {
                header: Some(err_header(
                    self.cluster_id,
                    DEFAULT_KEYSPACE_GROUP_ID,
                    ErrorType::InvalidValue,
                    keyspace_group_mod_revision_stale_error(),
                )),
                keyspace_group: None,
                mod_revision: catalog.mod_revision,
            };
        }

        let resolved = catalog.find_group_by_keyspace(request.keyspace_id);
        let mod_revision = catalog.mod_revision;

        let resolved = match resolved {
            Ok(resolved) => resolved,
            Err(RouteError::KeyspaceNotAssigned(keyspace_id)) => {
                return FindGroupByKeyspaceIdResponse {
                    header: Some(err_header(
                        self.cluster_id,
                        DEFAULT_KEYSPACE_GROUP_ID,
                        ErrorType::Unknown,
                        keyspace_not_assigned_error(keyspace_id),
                    )),
                    keyspace_group: None,
                    mod_revision,
                };
            }
            Err(RouteError::InvalidGroupId(group_id)) => {
                return FindGroupByKeyspaceIdResponse {
                    header: Some(err_header(
                        self.cluster_id,
                        group_id,
                        ErrorType::Unknown,
                        invalid_group_id_error(group_id),
                    )),
                    keyspace_group: None,
                    mod_revision,
                };
            }
        };

        let Some(handle) = self.local_handle(resolved.group_id).await else {
            return FindGroupByKeyspaceIdResponse {
                header: Some(err_header(
                    self.cluster_id,
                    resolved.group_id,
                    ErrorType::Unknown,
                    group_not_served_error(resolved.group_id),
                )),
                keyspace_group: None,
                mod_revision,
            };
        };

        let primary_addr = handle.primary_addr_for_response().await;
        FindGroupByKeyspaceIdResponse {
            header: Some(ok_header(self.cluster_id, resolved.group_id)),
            keyspace_group: Some(group_to_proto(&resolved.group, &primary_addr)),
            mod_revision,
        }
    }

    async fn get_min_ts(self: &Arc<Self>) -> GetMinTsResponse {
        let catalog = self.routing.read().await.clone();
        let handles: Vec<(u32, Arc<ManagedGroup>)> = self
            .groups
            .read()
            .await
            .iter()
            .map(|(group_id, handle)| (*group_id, Arc::clone(handle)))
            .collect();

        let mut min_ts: Option<Timestamp> = None;
        let mut asked_count = 0_u32;
        for (group_id, handle) in handles {
            if !handle.is_primary_elected() {
                return GetMinTsResponse {
                    header: Some(err_header(
                        self.cluster_id,
                        DEFAULT_KEYSPACE_GROUP_ID,
                        ErrorType::Unknown,
                        format!("keyspace group {group_id}'s primary is not elected"),
                    )),
                    timestamp: Some(Timestamp::default()),
                    keyspace_groups_serving: asked_count,
                    keyspace_groups_total: catalog.groups.len() as u32,
                };
            }
            if !handle.is_serving() {
                continue;
            }
            asked_count += 1;
            if catalog.group(group_id).is_some_and(is_split_target) {
                continue;
            }
            let timestamp = match handle.generate_tso_for_min_ts(1).await {
                Ok(timestamp) => timestamp,
                Err(error) => {
                    return GetMinTsResponse {
                        header: Some(err_header(
                            self.cluster_id,
                            DEFAULT_KEYSPACE_GROUP_ID,
                            ErrorType::Unknown,
                            error.to_string(),
                        )),
                        timestamp: Some(Timestamp::default()),
                        keyspace_groups_serving: asked_count,
                        keyspace_groups_total: catalog.groups.len() as u32,
                    };
                }
            };
            if min_ts.as_ref().is_none_or(|current| {
                timestamp.physical < current.physical
                    || (timestamp.physical == current.physical
                        && timestamp.logical < current.logical)
            }) {
                min_ts = Some(timestamp);
            }
        }

        GetMinTsResponse {
            header: Some(ok_header(self.cluster_id, DEFAULT_KEYSPACE_GROUP_ID)),
            timestamp: Some(min_ts.unwrap_or_default()),
            keyspace_groups_serving: asked_count,
            keyspace_groups_total: catalog.groups.len() as u32,
        }
    }

    async fn transfer_primary_default(&self, new_primary: Option<String>) -> Result<()> {
        let Some(handle) = self.local_handle(DEFAULT_KEYSPACE_GROUP_ID).await else {
            bail!("default keyspace group is not served by this host/pod");
        };
        let default_group = {
            let catalog = self.routing.read().await;
            catalog
                .group(DEFAULT_KEYSPACE_GROUP_ID)
                .cloned()
                .ok_or_else(|| anyhow!("default keyspace group is missing"))?
        };
        let local_addr = self.advertise_addr().await;
        let target = {
            let nodes = self.tso_nodes.read().await;
            pick_transfer_target(&nodes, &default_group, &local_addr, new_primary.as_deref())
        }
        .ok_or_else(|| anyhow!("no valid secondary to transfer primary"))?;
        handle.set_expected_primary(target).await
    }
}

fn participant_id(unique_name: &str) -> u64 {
    let mut hash = 1_469_598_103_934_665_603_u64;
    for byte in unique_name.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(1_099_511_628_211);
    }
    hash
}

fn group_to_proto(group: &KeyspaceGroup, primary_addr: &str) -> ProtoKeyspaceGroup {
    ProtoKeyspaceGroup {
        id: group.id,
        user_kind: group.user_kind.clone(),
        split_state: group
            .split_state
            .as_ref()
            .map(|state| crate::proto::tsopb::SplitState {
                split_source: state.split_source,
            }),
        members: group
            .members
            .iter()
            .map(|member| ProtoKeyspaceGroupMember {
                address: member.address.clone(),
                is_primary: !primary_addr.is_empty()
                    && equal_base_urls(&member.address, primary_addr),
            })
            .collect(),
    }
}

async fn load_cluster_id(client: &mut Client) -> Result<u64> {
    let mut retry_times = 0_u64;
    loop {
        let response = client.get(cluster_id_path(), None).await?;
        if let Some(value) = response.kvs().first().map(|kv| kv.value().to_vec()) {
            return Ok(decode_timestamp_ns(&value)?);
        }

        retry_times += 1;
        if retry_times % 500 == 0 {
            warn!("cluster id is not initialized in etcd, retrying");
        }
        sleep(CLUSTER_ID_RETRY_INTERVAL).await;
    }
}

#[derive(Clone)]
struct RpcService {
    state: Arc<AppState>,
}

#[tonic::async_trait]
impl Tso for RpcService {
    type TsoStream = tokio_stream::wrappers::ReceiverStream<Result<TsoResponse, Status>>;

    async fn tso(
        &self,
        request: Request<tonic::Streaming<TsoRequest>>,
    ) -> Result<TonicResponse<Self::TsoStream>, Status> {
        let mut stream = request.into_inner();
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        let state = Arc::clone(&self.state);
        tokio::spawn(async move {
            while let Some(item) = stream.next().await {
                let request = match item {
                    Ok(request) => request,
                    Err(error) => {
                        let _ = tx.send(Err(Status::unknown(error.to_string()))).await;
                        return;
                    }
                };
                let Some(header) = request.header.as_ref() else {
                    let _ = tx
                        .send(Err(Status::invalid_argument("missing request header")))
                        .await;
                    return;
                };
                if header.cluster_id != state.cluster_id() {
                    let _ = tx
                        .send(Err(Status::failed_precondition(format!(
                            "mismatch cluster id, need {} but got {}",
                            state.cluster_id(),
                            header.cluster_id
                        ))))
                        .await;
                    return;
                }
                let handle = match state
                    .route_tso_request(header.keyspace_id, header.keyspace_group_id)
                    .await
                {
                    Ok(handle) => handle,
                    Err(error) => {
                        let _ = tx.send(Err(error)).await;
                        return;
                    }
                };
                let timestamp = match handle.generate_tso_for_request(request.count).await {
                    Ok(timestamp) => timestamp,
                    Err(error) => {
                        let _ = tx.send(Err(Status::unknown(error.to_string()))).await;
                        return;
                    }
                };
                let response = TsoResponse {
                    header: Some(ok_header(state.cluster_id(), handle.group_id())),
                    count: request.count,
                    timestamp: Some(timestamp),
                };
                if tx.send(Ok(response)).await.is_err() {
                    return;
                }
            }
        });
        Ok(TonicResponse::new(
            tokio_stream::wrappers::ReceiverStream::new(rx),
        ))
    }

    async fn find_group_by_keyspace_id(
        &self,
        request: Request<FindGroupByKeyspaceIdRequest>,
    ) -> Result<TonicResponse<FindGroupByKeyspaceIdResponse>, Status> {
        Ok(TonicResponse::new(
            self.state
                .find_group_by_keyspace_id(request.get_ref())
                .await,
        ))
    }

    async fn get_min_ts(
        &self,
        _request: Request<GetMinTsRequest>,
    ) -> Result<TonicResponse<GetMinTsResponse>, Status> {
        Ok(TonicResponse::new(self.state.get_min_ts().await))
    }
}

#[derive(Clone)]
struct HttpState {
    state: Arc<AppState>,
}

#[derive(Debug)]
struct ResetTsRequest {
    tso: u64,
    force_use_larger: bool,
}

#[derive(Debug, Deserialize)]
struct TransferPrimaryRequest {
    #[serde(rename = "new_primary")]
    new_primary: Option<String>,
}

#[derive(Debug, Deserialize)]
struct GroupResetTsRequest {
    tso: String,
    #[serde(rename = "ignore-smaller")]
    ignore_smaller: bool,
    #[serde(rename = "skip-upper-bound-check")]
    skip_upper_bound_check: bool,
}

#[derive(Debug, Deserialize)]
struct WatchControlRequest {
    paused: bool,
}

// axum 0.7 captures path params with `:param`, not `{param}`.
const GROUP_RESET_TS_ROUTE: &str = "/tso/api/v1/debug/test/keyspace-groups/:group_id/reset-ts";
const GROUP_RESIGN_PRIMARY_ROUTE: &str =
    "/tso/api/v1/debug/test/keyspace-groups/:group_id/resign-primary";
const GROUP_WATCH_CONTROL_ROUTE: &str = "/tso/api/v1/debug/test/watch/keyspace-groups";

fn test_endpoints_enabled(config: &Config) -> bool {
    cfg!(debug_assertions) && config.enable_test_endpoints
}

fn fast_timers_enabled(config: &Config) -> bool {
    cfg!(debug_assertions) && config.test_fast_timers
}

#[derive(Debug, Serialize)]
struct StatusResponse {
    #[serde(rename = "build_ts")]
    build_ts: String,
    #[serde(rename = "git_hash")]
    git_hash: String,
    #[serde(rename = "version")]
    version: String,
    #[serde(rename = "start_timestamp")]
    start_timestamp: i64,
    #[serde(rename = "kernel_type")]
    kernel_type: String,
}

#[derive(Debug, Serialize)]
struct ParticipantResponse {
    #[serde(rename = "name")]
    name: String,
    #[serde(rename = "id")]
    id: u64,
    #[serde(rename = "listen_urls")]
    listen_urls: Vec<String>,
}

impl From<&Participant> for ParticipantResponse {
    fn from(participant: &Participant) -> Self {
        Self {
            name: participant.name.clone(),
            id: participant.id,
            listen_urls: participant.listen_urls.clone(),
        }
    }
}

#[derive(Debug, Serialize)]
struct KeyspaceGroupMemberResponse {
    #[serde(rename = "group")]
    group: KeyspaceGroup,
    #[serde(rename = "member")]
    member: ParticipantResponse,
    #[serde(rename = "is_primary")]
    is_primary: bool,
    #[serde(rename = "primary_id")]
    primary_id: u64,
}

async fn metrics_handler(State(state): State<HttpState>) -> Response {
    match state.state.metrics.render() {
        Ok(body) => (
            StatusCode::OK,
            [(
                axum::http::header::CONTENT_TYPE,
                HeaderValue::from_static("text/plain; version=0.0.4"),
            )],
            body,
        )
            .into_response(),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response(),
    }
}

async fn status_handler(State(state): State<HttpState>) -> Json<StatusResponse> {
    Json(StatusResponse {
        build_ts: GO_BUILD_TS.to_string(),
        git_hash: GO_GIT_HASH.to_string(),
        version: GO_RELEASE_VERSION.to_string(),
        start_timestamp: state.state.start_timestamp,
        kernel_type: GO_KERNEL_TYPE.to_string(),
    })
}

async fn health_handler(State(state): State<HttpState>) -> Response {
    match state.state.local_handle(DEFAULT_KEYSPACE_GROUP_ID).await {
        Some(handle) if handle.is_primary_elected() => (StatusCode::OK, "ok").into_response(),
        _ => (StatusCode::INTERNAL_SERVER_ERROR, "no primary elected").into_response(),
    }
}

async fn config_handler(State(state): State<HttpState>) -> Json<Config> {
    Json(state.state.current_config().await)
}

async fn keyspace_group_members_handler(
    State(state): State<HttpState>,
) -> Json<BTreeMap<u32, KeyspaceGroupMemberResponse>> {
    let handles: Vec<(u32, Arc<ManagedGroup>)> = state
        .state
        .groups
        .read()
        .await
        .iter()
        .map(|(group_id, handle)| (*group_id, Arc::clone(handle)))
        .collect();
    let catalog = state.state.routing.read().await.clone();
    let mut response = BTreeMap::new();
    for (group_id, handle) in handles {
        if let Some(group) = catalog.group(group_id) {
            response.insert(
                group_id,
                KeyspaceGroupMemberResponse {
                    group: group.clone(),
                    member: ParticipantResponse::from(&handle.participant()),
                    is_primary: handle.is_serving(),
                    primary_id: handle.primary_id(),
                },
            );
        }
    }
    Json(response)
}

fn parse_reset_ts_request(body: &[u8]) -> Result<ResetTsRequest, String> {
    let payload: serde_json::Map<String, serde_json::Value> =
        serde_json::from_slice(body).map_err(|error| error.to_string())?;

    let Some(serde_json::Value::String(tso_value)) = payload.get("tso") else {
        return Err("invalid tso value".to_string());
    };
    if tso_value.is_empty() {
        return Err("invalid tso value".to_string());
    }
    let tso = tso_value
        .parse::<u64>()
        .map_err(|_| "invalid tso value".to_string())?;

    let force_use_larger = match payload.get("force-use-larger") {
        None => false,
        Some(serde_json::Value::Bool(value)) => *value,
        Some(_) => return Err("invalid force-use-larger value".to_string()),
    };

    Ok(ResetTsRequest {
        tso,
        force_use_larger,
    })
}

async fn reset_ts_handler(State(state): State<HttpState>, body: Bytes) -> Response {
    let request = match parse_reset_ts_request(body.as_ref()) {
        Ok(request) => request,
        Err(error) => return (StatusCode::BAD_REQUEST, error).into_response(),
    };
    let Some(handle) = state.state.local_handle(DEFAULT_KEYSPACE_GROUP_ID).await else {
        return (StatusCode::FORBIDDEN, "not serving").into_response();
    };
    match handle
        .reset_tso(
            request.tso,
            request.force_use_larger,
            request.force_use_larger,
        )
        .await
    {
        Ok(()) => (StatusCode::OK, "Reset ts successfully.").into_response(),
        Err(error) => (StatusCode::FORBIDDEN, error.to_string()).into_response(),
    }
}

async fn change_log_level_handler(
    State(state): State<HttpState>,
    Json(level): Json<String>,
) -> Response {
    if let Err(error) = logging::set_level(&level) {
        return (StatusCode::BAD_REQUEST, error.to_string()).into_response();
    }
    state.state.config.write().await.set_log_level(level);
    (StatusCode::OK, "The log level is updated.").into_response()
}

#[cfg(unix)]
async fn wait_for_shutdown_signal() {
    use tokio::signal::unix::{signal as unix_signal, SignalKind};

    let mut terminate =
        unix_signal(SignalKind::terminate()).expect("installing SIGTERM handler should not fail");
    tokio::select! {
        _ = signal::ctrl_c() => {}
        _ = terminate.recv() => {}
    }
}

#[cfg(not(unix))]
async fn wait_for_shutdown_signal() {
    let _ = signal::ctrl_c().await;
}

async fn transfer_primary_handler(
    State(state): State<HttpState>,
    Json(request): Json<TransferPrimaryRequest>,
) -> Response {
    match state
        .state
        .transfer_primary_default(request.new_primary)
        .await
    {
        Ok(()) => (StatusCode::OK, Json("success")).into_response(),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response(),
    }
}

async fn group_reset_ts_handler(
    Path(group_id): Path<u32>,
    State(state): State<HttpState>,
    Json(request): Json<GroupResetTsRequest>,
) -> Response {
    if !test_endpoints_enabled(&state.state.current_config().await) {
        return StatusCode::NOT_FOUND.into_response();
    }
    let tso = match request.tso.parse::<u64>() {
        Ok(value) => value,
        Err(_) => return (StatusCode::BAD_REQUEST, "invalid tso value").into_response(),
    };
    let Some(handle) = state.state.local_handle(group_id).await else {
        return (StatusCode::FORBIDDEN, "not serving").into_response();
    };
    match handle
        .reset_tso(tso, request.ignore_smaller, request.skip_upper_bound_check)
        .await
    {
        Ok(()) => (StatusCode::OK, "Reset ts successfully.").into_response(),
        Err(error) => (StatusCode::FORBIDDEN, error.to_string()).into_response(),
    }
}

async fn group_resign_primary_handler(
    Path(group_id): Path<u32>,
    State(state): State<HttpState>,
) -> Response {
    if !test_endpoints_enabled(&state.state.current_config().await) {
        return StatusCode::NOT_FOUND.into_response();
    }
    let Some(handle) = state.state.local_handle(group_id).await else {
        return (StatusCode::FORBIDDEN, "not serving").into_response();
    };
    match handle.resign_primary().await {
        Ok(()) => (StatusCode::OK, "success").into_response(),
        Err(error) => (StatusCode::FORBIDDEN, error.to_string()).into_response(),
    }
}

async fn group_watch_control_handler(
    State(state): State<HttpState>,
    Json(request): Json<WatchControlRequest>,
) -> Response {
    if !test_endpoints_enabled(&state.state.current_config().await) {
        return StatusCode::NOT_FOUND.into_response();
    }
    state
        .state
        .test_controls
        .pause_group_watch
        .store(request.paused, Ordering::Release);
    StatusCode::OK.into_response()
}

fn is_grpc_request(request: &http::Request<Body>) -> bool {
    request.version() == Version::HTTP_2
        && request
            .headers()
            .get(axum::http::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.starts_with("application/grpc"))
}

fn internal_error_response(message: &str) -> http::Response<Body> {
    http::Response::builder()
        .status(StatusCode::INTERNAL_SERVER_ERROR)
        .body(Body::from(message.to_owned()))
        .expect("building error response should not fail")
}

async fn serve_inner<F>(config: Config, shutdown: F) -> Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    let state = AppState::new(config).await?;
    state.register_service().await?;

    let group_watch = Arc::clone(&state);
    tokio::spawn(async move { group_watch.group_watch_loop().await });
    let registry_watch = Arc::clone(&state);
    tokio::spawn(async move { registry_watch.registry_watch_loop().await });
    let priority_check = Arc::clone(&state);
    tokio::spawn(async move { priority_check.primary_priority_check_loop().await });
    let merge_check = Arc::clone(&state);
    tokio::spawn(async move { merge_check.merge_check_loop().await });
    let split_patrol = Arc::clone(&state);
    tokio::spawn(async move { split_patrol.group_split_patrol_loop().await });
    let deleted_cleaner = Arc::clone(&state);
    tokio::spawn(async move { deleted_cleaner.deleted_group_cleaner_loop().await });

    let rpc_service = RpcService {
        state: Arc::clone(&state),
    };
    let (mut health, health_service) = health_reporter();
    health.set_serving::<TsoServer<RpcService>>().await;

    let grpc = Server::builder()
        .add_service(health_service)
        .add_service(TsoServer::new(rpc_service))
        .into_service::<tonic::body::BoxBody>();

    let http_state = HttpState {
        state: Arc::clone(&state),
    };
    let mut http = Router::new()
        .route("/metrics", get(metrics_handler))
        .route("/status", get(status_handler))
        .route("/health", get(health_handler))
        .route("/tso/api/v1/health", get(health_handler))
        .route("/tso/api/v1/config", get(config_handler))
        .route(
            "/tso/api/v1/keyspace-groups/members",
            get(keyspace_group_members_handler),
        )
        .route("/tso/api/v1/admin/reset-ts", post(reset_ts_handler))
        .route("/tso/api/v1/admin/log", put(change_log_level_handler))
        .route(
            "/tso/api/v1/primary/transfer",
            post(transfer_primary_handler),
        );
    if test_endpoints_enabled(&state.current_config().await) {
        http = http
            .route(GROUP_RESET_TS_ROUTE, post(group_reset_ts_handler))
            .route(
                GROUP_RESIGN_PRIMARY_ROUTE,
                post(group_resign_primary_handler),
            )
            .route(GROUP_WATCH_CONTROL_ROUTE, put(group_watch_control_handler));
    }
    let http = http.with_state(http_state).into_service::<Body>();

    let service = tower::service_fn(move |request: http::Request<Body>| {
        let http = http.clone();
        let grpc = grpc.clone();
        async move {
            if is_grpc_request(&request) {
                match grpc.oneshot(request.map(tonic::body::boxed)).await {
                    Ok(response) => Ok::<_, Infallible>(response.map(Body::new)),
                    Err(error) => {
                        warn!("gRPC request dispatch failed: {error}");
                        Ok(internal_error_response("gRPC dispatch failed"))
                    }
                }
            } else {
                match http.oneshot(request).await {
                    Ok(response) => Ok(response),
                    Err(never) => match never {},
                }
            }
        }
    });

    let listener =
        tokio::net::TcpListener::bind(state.current_config().await.listen_socket_addr()?).await?;
    info!("tso-server-rs listening on {}", listener.local_addr()?);
    let serve_result = axum::serve(listener, Shared::new(service))
        .with_graceful_shutdown(shutdown)
        .await;
    state.close().await;
    serve_result?;
    Ok(())
}

/// Starts the current server implementation until `shutdown` resolves.
pub async fn serve_with_shutdown<F>(config: Config, shutdown: F) -> Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    serve_inner(config, shutdown).await
}

/// Starts the current server implementation.
pub async fn serve(config: Config) -> Result<()> {
    serve_with_shutdown(config, wait_for_shutdown_signal()).await
}

#[cfg(test)]
mod tests {
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    use super::*;

    #[test]
    fn test_participant_id_is_stable() {
        assert_eq!(
            participant_id("http://127.0.0.1:3379-00000"),
            participant_id("http://127.0.0.1:3379-00000")
        );
    }

    #[test]
    fn test_default_group_json_fixture() {
        let encoded =
            crate::codec::encode_keyspace_group(&synthesize_default_group("http://127.0.0.1:3379"))
                .unwrap();
        assert_eq!(
            String::from_utf8(encoded).unwrap(),
            r#"{"id":0,"user-kind":"basic","members":[{"address":"http://127.0.0.1:3379","priority":0}],"keyspaces":[0]}"#
        );
    }

    #[test]
    fn test_compose_tso_matches_go_contract() {
        assert_eq!(
            crate::oracle::compose_tso(1_704_164_645_678, 42),
            446_736_536_876_613_674
        );
    }

    #[test]
    fn test_routing_catalog_defaults_unknown_keyspace_to_default_group() {
        let catalog = RoutingCatalog::from_snapshot(BTreeMap::new(), 5, "http://127.0.0.1:3379");
        let resolved = catalog.find_group_by_keyspace(123).unwrap();
        assert_eq!(resolved.group_id, DEFAULT_KEYSPACE_GROUP_ID);
        assert_eq!(resolved.group.keyspaces, vec![0]);
    }

    #[test]
    fn test_routing_catalog_routes_to_non_default_group() {
        let mut groups = BTreeMap::new();
        groups.insert(
            42,
            KeyspaceGroup {
                id: 42,
                user_kind: "standard".to_string(),
                split_state: None,
                merge_state: None,
                members: vec![KeyspaceGroupMember {
                    address: "http://127.0.0.1:3379".to_string(),
                    priority: 0,
                }],
                keyspaces: vec![100, 101],
            },
        );
        let catalog = RoutingCatalog::from_snapshot(groups, 6, "http://127.0.0.1:3379");
        let resolved = catalog
            .resolve_tso_request(100, DEFAULT_KEYSPACE_GROUP_ID)
            .unwrap();
        assert_eq!(resolved.group_id, 42);
        assert_eq!(catalog.mod_revision, 6);
    }

    #[test]
    fn test_routing_catalog_default_uses_min_mod_revision() {
        let catalog = RoutingCatalog::default();
        assert_eq!(catalog.mod_revision, MIN_REQUESTED_GROUP_REVISION);
    }

    #[test]
    fn test_routing_catalog_rejects_large_group_id() {
        let catalog = RoutingCatalog::from_snapshot(BTreeMap::new(), 1, "http://127.0.0.1:3379");
        assert!(matches!(
            catalog.resolve_tso_request(0, MAX_KEYSPACE_GROUP_COUNT_IN_USE),
            Err(RouteError::InvalidGroupId(_))
        ));
    }

    #[test]
    fn test_leadership_state_tracks_primary_lease() {
        let mut leadership = LeadershipState::new();
        leadership.primary_lease_id = Some(11);
        leadership.expected_primary_lease_id = Some(22);

        assert!(leadership.tracks_lease(11, LeadershipLeaseKind::Primary));
        assert!(!leadership.tracks_lease(22, LeadershipLeaseKind::Primary));
    }

    #[test]
    fn test_leadership_state_tracks_expected_primary_lease() {
        let mut leadership = LeadershipState::new();
        leadership.primary_lease_id = Some(11);
        leadership.expected_primary_lease_id = Some(22);

        assert!(leadership.tracks_lease(22, LeadershipLeaseKind::ExpectedPrimary));
        assert!(!leadership.tracks_lease(11, LeadershipLeaseKind::ExpectedPrimary));
    }

    #[test]
    fn test_pick_transfer_target_accepts_registry_name() {
        let mut entries = BTreeMap::new();
        entries.insert(
            "http://127.0.0.1:3380".to_string(),
            ServiceRegistryEntry {
                name: "tso-1".to_string(),
                service_addr: "http://127.0.0.1:3380".to_string(),
                version: "v0.0.0".to_string(),
                git_hash: "unknown".to_string(),
                deploy_path: "/tmp".to_string(),
                start_timestamp: 1,
            },
        );
        let nodes = TsoNodeCatalog::from_snapshot(entries, 7);
        let group = KeyspaceGroup {
            id: 0,
            user_kind: "basic".to_string(),
            split_state: None,
            merge_state: None,
            members: vec![KeyspaceGroupMember {
                address: "http://127.0.0.1:3380".to_string(),
                priority: 100,
            }],
            keyspaces: vec![0],
        };
        assert_eq!(
            pick_transfer_target(&nodes, &group, "http://127.0.0.1:3379", Some("tso-1")),
            Some("http://127.0.0.1:3380".to_string())
        );
    }

    #[test]
    fn test_pick_priority_rebalance_target_prefers_highest_priority_alive_member() {
        let mut entries = BTreeMap::new();
        entries.insert(
            "http://127.0.0.1:3380".to_string(),
            ServiceRegistryEntry {
                name: "tso-1".to_string(),
                service_addr: "http://127.0.0.1:3380".to_string(),
                version: "v0.0.0".to_string(),
                git_hash: "unknown".to_string(),
                deploy_path: "/tmp".to_string(),
                start_timestamp: 1,
            },
        );
        entries.insert(
            "http://127.0.0.1:3381".to_string(),
            ServiceRegistryEntry {
                name: "tso-2".to_string(),
                service_addr: "http://127.0.0.1:3381".to_string(),
                version: "v0.0.0".to_string(),
                git_hash: "unknown".to_string(),
                deploy_path: "/tmp".to_string(),
                start_timestamp: 1,
            },
        );
        let nodes = TsoNodeCatalog::from_snapshot(entries, 7);
        let group = KeyspaceGroup {
            id: 42,
            user_kind: "standard".to_string(),
            split_state: None,
            merge_state: None,
            members: vec![
                KeyspaceGroupMember {
                    address: "http://127.0.0.1:3379".to_string(),
                    priority: 1,
                },
                KeyspaceGroupMember {
                    address: "http://127.0.0.1:3380".to_string(),
                    priority: 10,
                },
                KeyspaceGroupMember {
                    address: "http://127.0.0.1:3381".to_string(),
                    priority: 100,
                },
            ],
            keyspaces: vec![100],
        };
        assert_eq!(
            pick_priority_rebalance_target(&nodes, &group, "http://127.0.0.1:3379"),
            Some("http://127.0.0.1:3381".to_string())
        );
    }

    #[test]
    fn test_parse_reset_ts_request_matches_go_validation() {
        let request =
            parse_reset_ts_request(br#"{"tso":"121312","force-use-larger":true}"#).unwrap();
        assert_eq!(request.tso, 121_312);
        assert!(request.force_use_larger);

        let request = parse_reset_ts_request(br#"{"tso":"121312"}"#).unwrap();
        assert_eq!(request.tso, 121_312);
        assert!(!request.force_use_larger);

        assert_eq!(
            parse_reset_ts_request(br#"{}"#).unwrap_err(),
            "invalid tso value"
        );
        assert_eq!(
            parse_reset_ts_request(br#"{"tso":""}"#).unwrap_err(),
            "invalid tso value"
        );
        assert_eq!(
            parse_reset_ts_request(br#"{"tso":"abc"}"#).unwrap_err(),
            "invalid tso value"
        );
        assert_eq!(
            parse_reset_ts_request(br#"{"tso":"121312","force-use-larger":"yes"}"#).unwrap_err(),
            "invalid force-use-larger value"
        );
    }

    #[tokio::test]
    async fn test_group_reset_ts_route_matches_numeric_group_id() {
        async fn handler(Path(group_id): Path<u32>) -> StatusCode {
            assert_eq!(group_id, 42);
            StatusCode::OK
        }

        let response = Router::new()
            .route(GROUP_RESET_TS_ROUTE, post(handler))
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/tso/api/v1/debug/test/keyspace-groups/42/reset-ts")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[test]
    fn test_status_json_matches_go_field_names() {
        let encoded = serde_json::to_string(&StatusResponse {
            build_ts: GO_BUILD_TS.to_string(),
            git_hash: GO_GIT_HASH.to_string(),
            version: GO_RELEASE_VERSION.to_string(),
            start_timestamp: 123,
            kernel_type: GO_KERNEL_TYPE.to_string(),
        })
        .unwrap();
        assert_eq!(
            encoded,
            r#"{"build_ts":"None","git_hash":"None","version":"None","start_timestamp":123,"kernel_type":"Classic"}"#
        );
    }

    #[test]
    fn test_metrics_render_includes_pd_server_info() {
        let metrics = Metrics::new(123).unwrap();
        let rendered = metrics.render().unwrap();
        assert!(rendered.contains("pd_server_info"));
        assert!(rendered.contains(r#"version="None""#));
        assert!(rendered.contains(r#"hash="None""#));
        assert!(rendered.contains(" 123\n"));
    }

    #[test]
    fn test_registry_key_service_addr_extracts_raw_service_addr() {
        let prefix = service_registry_prefix(9527);
        assert_eq!(
            registry_key_service_addr(&prefix, "/ms/9527/tso/registry/http://127.0.0.1:3379")
                .unwrap(),
            "http://127.0.0.1:3379"
        );
    }

    #[test]
    fn test_split_target_reset_tso_only_when_source_is_ahead() {
        let split_source = Timestamp {
            physical: 1_704_164_645_678,
            logical: 42,
            suffix_bits: 0,
        };
        let split_target = Timestamp {
            physical: 1_704_164_645_677,
            logical: 100,
            suffix_bits: 0,
        };
        assert_eq!(
            split_target_reset_tso(&split_source, &split_target),
            Some(compose_tso(1_704_164_645_679, 42))
        );
        assert_eq!(split_target_reset_tso(&split_target, &split_source), None);
    }

    #[test]
    fn test_merged_target_reset_tso_uses_max_persisted_timestamp() {
        assert_eq!(
            merged_target_reset_tso(&[1_000_000_000, 5_000_000_000, 3_000_000_000]),
            Some(compose_tso(5_000, 1))
        );
        assert_eq!(merged_target_reset_tso(&[]), None);
    }

    #[test]
    fn test_split_and_merge_group_classification() {
        let split_target = KeyspaceGroup {
            id: 42,
            user_kind: "standard".to_string(),
            split_state: Some(crate::codec::SplitState { split_source: 1 }),
            merge_state: None,
            members: Vec::new(),
            keyspaces: vec![100],
        };
        assert!(is_split_target(&split_target));
        assert_eq!(split_source_id(&split_target), Some(1));

        let merge_target = KeyspaceGroup {
            id: 0,
            user_kind: "basic".to_string(),
            split_state: None,
            merge_state: Some(crate::codec::MergeState {
                merge_list: vec![42, 43],
            }),
            members: Vec::new(),
            keyspaces: vec![0, 100],
        };
        assert!(is_merge_target(&merge_target));
    }

    #[test]
    fn test_merge_source_still_in_use_checks_active_merge_targets() {
        let mut groups = BTreeMap::new();
        groups.insert(
            0,
            KeyspaceGroup {
                id: 0,
                user_kind: "basic".to_string(),
                split_state: None,
                merge_state: Some(crate::codec::MergeState {
                    merge_list: vec![42, 43],
                }),
                members: Vec::new(),
                keyspaces: vec![0, 100],
            },
        );
        assert!(merge_source_still_in_use(&groups, 42));
        assert!(!merge_source_still_in_use(&groups, 99));
    }

    #[test]
    fn test_tso_node_catalog_reports_base_url_liveness() {
        let mut entries = BTreeMap::new();
        entries.insert(
            "http://127.0.0.1:3380".to_string(),
            ServiceRegistryEntry {
                name: "tso-1".to_string(),
                service_addr: "http://127.0.0.1:3380".to_string(),
                version: "v0.0.0".to_string(),
                git_hash: "unknown".to_string(),
                deploy_path: "/tmp".to_string(),
                start_timestamp: 1,
            },
        );
        let nodes = TsoNodeCatalog::from_snapshot(entries, 7);
        assert!(nodes.is_alive("127.0.0.1:3380"));
        assert_eq!(
            nodes.resolve_service_addr("127.0.0.1:3380"),
            Some("http://127.0.0.1:3380".to_string())
        );
        assert!(!nodes.is_alive("http://127.0.0.1:3390"));
    }

    #[test]
    fn test_normalize_group_and_assignment_rules() {
        let normalized_default = normalize_group(
            KeyspaceGroup {
                id: 0,
                user_kind: String::new(),
                split_state: None,
                merge_state: None,
                members: Vec::new(),
                keyspaces: vec![2, 0, 0],
            },
            "http://127.0.0.1:3379",
        );
        assert_eq!(normalized_default.user_kind, "basic");
        assert_eq!(normalized_default.members.len(), 1);
        assert_eq!(normalized_default.keyspaces, vec![0, 2]);
        assert!(is_assigned_to_me(
            &normalized_default,
            "http://127.0.0.1:3379"
        ));

        let normalized_non_default = normalize_group(
            KeyspaceGroup {
                id: 42,
                user_kind: "standard".to_string(),
                split_state: None,
                merge_state: None,
                members: vec![KeyspaceGroupMember {
                    address: "http://127.0.0.1:3380".to_string(),
                    priority: 0,
                }],
                keyspaces: vec![0, 10, 10],
            },
            "http://127.0.0.1:3379",
        );
        assert_eq!(normalized_non_default.keyspaces, vec![10]);
        assert!(!is_assigned_to_me(
            &normalized_non_default,
            "http://127.0.0.1:3379"
        ));
    }

    #[test]
    fn test_routing_catalog_without_default_reports_unassigned_keyspace() {
        assert!(matches!(
            RoutingCatalog::default().find_group_by_keyspace(99),
            Err(RouteError::KeyspaceNotAssigned(99))
        ));
    }

    #[test]
    fn test_pick_transfer_target_prefers_first_alive_secondary_member() {
        let mut entries = BTreeMap::new();
        entries.insert(
            "http://127.0.0.1:3380".to_string(),
            ServiceRegistryEntry {
                name: "tso-1".to_string(),
                service_addr: "http://127.0.0.1:3380".to_string(),
                version: "v0.0.0".to_string(),
                git_hash: "unknown".to_string(),
                deploy_path: "/tmp".to_string(),
                start_timestamp: 1,
            },
        );
        let nodes = TsoNodeCatalog::from_snapshot(entries, 7);
        let group = KeyspaceGroup {
            id: 0,
            user_kind: "basic".to_string(),
            split_state: None,
            merge_state: None,
            members: vec![
                KeyspaceGroupMember {
                    address: "http://127.0.0.1:3379".to_string(),
                    priority: 1,
                },
                KeyspaceGroupMember {
                    address: "http://127.0.0.1:3380".to_string(),
                    priority: 1,
                },
            ],
            keyspaces: vec![0],
        };
        assert_eq!(
            pick_transfer_target(&nodes, &group, "http://127.0.0.1:3379", None),
            Some("http://127.0.0.1:3380".to_string())
        );
        assert_eq!(
            pick_transfer_target(&nodes, &group, "http://127.0.0.1:3379", Some("tso-missing")),
            None
        );
    }

    #[test]
    fn test_compare_timestamps_and_uninitialized_error_detection() {
        let earlier = Timestamp {
            physical: 10,
            logical: 1,
            suffix_bits: 0,
        };
        let later = Timestamp {
            physical: 10,
            logical: 2,
            suffix_bits: 0,
        };
        assert_eq!(
            compare_timestamps(&earlier, &later),
            std::cmp::Ordering::Less
        );

        let error = OracleState::default().generate(1).unwrap_err();
        assert!(is_uninitialized_timestamp_error(&error));
    }

    #[test]
    fn test_group_to_proto_marks_primary_member() {
        let group = KeyspaceGroup {
            id: 42,
            user_kind: "standard".to_string(),
            split_state: None,
            merge_state: None,
            members: vec![
                KeyspaceGroupMember {
                    address: "http://127.0.0.1:3379".to_string(),
                    priority: 1,
                },
                KeyspaceGroupMember {
                    address: "http://127.0.0.1:3380".to_string(),
                    priority: 1,
                },
            ],
            keyspaces: vec![100],
        };
        let proto = group_to_proto(&group, "127.0.0.1:3380");
        assert_eq!(proto.id, 42);
        assert!(!proto.members[0].is_primary);
        assert!(proto.members[1].is_primary);
    }

    #[test]
    fn test_group_transition_guard_allows_one_active_operation() {
        let guard = ParkingMutex::new(BTreeSet::new());
        assert!(AppState::begin_group_transition(&guard, 1));
        assert!(!AppState::begin_group_transition(&guard, 1));
        AppState::finish_group_transition(&guard, 1);
        assert!(AppState::begin_group_transition(&guard, 1));
    }

    #[test]
    fn test_is_grpc_request_and_internal_error_response() {
        let grpc = http::Request::builder()
            .version(Version::HTTP_2)
            .header(axum::http::header::CONTENT_TYPE, "application/grpc+proto")
            .body(Body::empty())
            .unwrap();
        assert!(is_grpc_request(&grpc));

        let http = http::Request::builder()
            .version(Version::HTTP_11)
            .header(axum::http::header::CONTENT_TYPE, "application/json")
            .body(Body::empty())
            .unwrap();
        assert!(!is_grpc_request(&http));

        let response = internal_error_response("boom");
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    }

    #[test]
    fn test_leadership_lease_kind_labels() {
        assert_eq!(LeadershipLeaseKind::Primary.label(), "primary");
        assert_eq!(
            LeadershipLeaseKind::ExpectedPrimary.label(),
            "expected-primary"
        );
    }

    #[test]
    fn test_keyspace_group_error_strings_match_go_codes() {
        assert_eq!(
            keyspace_not_assigned_error(5555),
            "[PD:tso:ErrKeyspaceNotAssigned]the keyspace 5555 isn't assigned to any keyspace group"
        );
        assert_eq!(
            keyspace_group_mod_revision_stale_error(),
            "[PD:keyspace:ErrKeyspaceGroupModRevisionStale]keyspace group mod revision is stale"
        );
        assert_eq!(
            group_is_merging_error(0),
            "[PD:tso:ErrKeyspaceGroupIsMerging]the keyspace group 0 is merging"
        );
        assert_eq!(
            group_not_served_error(7),
            "[PD:tso:ErrGetAllocator]get allocator failed, requested keyspace group with id 7 is not served by this host/pod"
        );
    }

    #[test]
    fn test_ok_header_and_invalid_group_id_error_match_go_contract() {
        let header = ok_header(9527, 42);
        assert_eq!(header.cluster_id, 9527);
        assert!(header.error.is_none());
        assert_eq!(header.keyspace_id, 0);
        assert_eq!(header.keyspace_group_id, 42);
        assert_eq!(
            invalid_group_id_error(MAX_KEYSPACE_GROUP_COUNT_IN_USE),
            format!(
                "[PD:tso:ErrKeyspaceGroupIDInvalid]the keyspace group id is invalid, {} shouldn't >= {}",
                MAX_KEYSPACE_GROUP_COUNT_IN_USE, MAX_KEYSPACE_GROUP_COUNT_IN_USE
            )
        );
    }

    #[test]
    fn test_now_millis_tracks_current_unix_time() {
        let before = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;
        let now = now_millis();
        let after = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;
        assert!(before <= now);
        assert!(now <= after);
    }

    #[test]
    fn test_routing_catalog_group_lookup_and_default_fallbacks() {
        let default_group = synthesize_default_group("http://127.0.0.1:3379");
        let mut groups = BTreeMap::new();
        groups.insert(DEFAULT_KEYSPACE_GROUP_ID, default_group.clone());
        let catalog = RoutingCatalog::from_snapshot(groups, 5, "http://127.0.0.1:3379");
        assert_eq!(catalog.group(DEFAULT_KEYSPACE_GROUP_ID).unwrap().id, 0);

        let resolved = catalog
            .resolve_tso_request(999, DEFAULT_KEYSPACE_GROUP_ID)
            .unwrap();
        assert_eq!(resolved.group_id, DEFAULT_KEYSPACE_GROUP_ID);
        assert_eq!(resolved.group.keyspaces, default_group.keyspaces);

        let stale_catalog = RoutingCatalog {
            mod_revision: MIN_REQUESTED_GROUP_REVISION,
            groups: BTreeMap::from([(DEFAULT_KEYSPACE_GROUP_ID, default_group.clone())]),
            keyspace_lookup: BTreeMap::from([(123, 777)]),
        };
        let resolved = stale_catalog.find_group_by_keyspace(123).unwrap();
        assert_eq!(resolved.group_id, DEFAULT_KEYSPACE_GROUP_ID);
        assert_eq!(resolved.group.keyspaces, default_group.keyspaces);
    }

    #[test]
    fn test_tso_node_catalog_insert_and_remove_update_revision() {
        let mut nodes = TsoNodeCatalog::default();
        let entry = ServiceRegistryEntry {
            name: "tso-1".to_string(),
            service_addr: "http://127.0.0.1:3380".to_string(),
            version: "v0.0.0".to_string(),
            git_hash: "unknown".to_string(),
            deploy_path: "/tmp".to_string(),
            start_timestamp: 1,
        };

        nodes.insert(entry, 8);
        assert_eq!(nodes.mod_revision, 8);
        assert!(nodes.entries.contains_key("http://127.0.0.1:3380"));

        nodes.remove("http://127.0.0.1:3380", 9);
        assert_eq!(nodes.mod_revision, 9);
        assert!(nodes.entries.is_empty());
    }

    #[test]
    fn test_participant_response_clones_proto_participant() {
        let participant = Participant {
            name: "tso-1".to_string(),
            id: 42,
            listen_urls: vec!["http://127.0.0.1:3379".to_string()],
        };

        let response = ParticipantResponse::from(&participant);
        assert_eq!(response.name, "tso-1");
        assert_eq!(response.id, 42);
        assert_eq!(response.listen_urls, participant.listen_urls);
    }
}
