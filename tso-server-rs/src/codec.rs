//! Wire-compatible codecs for etcd values and HTTP payloads.

use anyhow::{bail, Context, Result};
use prost::Message;
use serde::de::Deserializer;
use serde::{Deserialize, Serialize};

use crate::proto::tsopb::Participant;

/// Mirrors Go's discovery.ServiceRegistryEntry JSON layout.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct ServiceRegistryEntry {
    #[serde(rename = "name")]
    pub name: String,
    #[serde(rename = "service-addr")]
    pub service_addr: String,
    #[serde(rename = "version")]
    pub version: String,
    #[serde(rename = "git-hash")]
    pub git_hash: String,
    #[serde(rename = "deploy-path")]
    pub deploy_path: String,
    #[serde(rename = "start-timestamp")]
    pub start_timestamp: i64,
}

/// Mirrors Go's endpoint.KeyspaceGroupMember JSON layout.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct KeyspaceGroupMember {
    #[serde(rename = "address")]
    pub address: String,
    #[serde(rename = "priority")]
    pub priority: i32,
}

/// Mirrors Go's endpoint.SplitState JSON layout.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct SplitState {
    #[serde(rename = "split-source")]
    pub split_source: u32,
}

/// Mirrors Go's endpoint.MergeState JSON layout.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct MergeState {
    #[serde(
        rename = "merge-list",
        default,
        deserialize_with = "deserialize_default_on_null"
    )]
    pub merge_list: Vec<u32>,
}

/// Mirrors Go's endpoint.KeyspaceGroup JSON layout.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct KeyspaceGroup {
    #[serde(rename = "id")]
    pub id: u32,
    #[serde(rename = "user-kind")]
    pub user_kind: String,
    #[serde(rename = "split-state", skip_serializing_if = "Option::is_none")]
    pub split_state: Option<SplitState>,
    #[serde(rename = "merge-state", skip_serializing_if = "Option::is_none")]
    pub merge_state: Option<MergeState>,
    #[serde(
        rename = "members",
        default,
        deserialize_with = "deserialize_default_on_null"
    )]
    pub members: Vec<KeyspaceGroupMember>,
    #[serde(
        rename = "keyspaces",
        default,
        deserialize_with = "deserialize_default_on_null"
    )]
    pub keyspaces: Vec<u32>,
}

fn deserialize_default_on_null<'de, D, T>(deserializer: D) -> std::result::Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de> + Default,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

/// Encodes a timestamp value exactly like Go's typeutil.Uint64ToBytes.
pub fn encode_timestamp_ns(value: u64) -> [u8; 8] {
    value.to_be_bytes()
}

/// Decodes a timestamp value exactly like Go's typeutil.BytesToUint64.
pub fn decode_timestamp_ns(value: &[u8]) -> Result<u64> {
    if value.len() != 8 {
        bail!("invalid timestamp length {}", value.len());
    }
    let mut bytes = [0_u8; 8];
    bytes.copy_from_slice(value);
    Ok(u64::from_be_bytes(bytes))
}

/// Encodes one service registry entry to JSON bytes.
pub fn encode_registry_entry(entry: &ServiceRegistryEntry) -> Result<Vec<u8>> {
    Ok(serde_json::to_vec(entry)?)
}

/// Decodes one service registry entry from JSON bytes.
pub fn decode_registry_entry(value: &[u8]) -> Result<ServiceRegistryEntry> {
    Ok(serde_json::from_slice(value)?)
}

/// Encodes one keyspace-group definition to JSON bytes.
pub fn encode_keyspace_group(group: &KeyspaceGroup) -> Result<Vec<u8>> {
    Ok(serde_json::to_vec(group)?)
}

/// Decodes one keyspace-group definition from JSON bytes.
pub fn decode_keyspace_group(value: &[u8]) -> Result<KeyspaceGroup> {
    Ok(serde_json::from_slice(value)?)
}

/// Encodes a participant protobuf exactly like the Go implementation.
pub fn encode_participant(participant: &Participant) -> Vec<u8> {
    participant.encode_to_vec()
}

/// Decodes a participant protobuf value.
pub fn decode_participant(value: &[u8]) -> Result<Participant> {
    Participant::decode(value).context("failed to decode participant")
}

/// Trims the URL scheme from a service address.
pub fn trim_scheme(value: &str) -> &str {
    value
        .strip_prefix("http://")
        .or_else(|| value.strip_prefix("https://"))
        .unwrap_or(value)
}

/// Checks whether two service URLs are the same after stripping the scheme.
pub fn equal_base_urls(left: &str, right: &str) -> bool {
    trim_scheme(left) == trim_scheme(right)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_timestamp_bytes() {
        assert_eq!(
            hex::encode(encode_timestamp_ns(1_704_164_645_678_900_000)),
            "17a668b758786320"
        );
    }

    #[test]
    fn test_registry_entry_json() {
        let encoded = encode_registry_entry(&ServiceRegistryEntry {
            name: "tso-0".to_string(),
            service_addr: "http://127.0.0.1:3379".to_string(),
            version: "v8.0.0".to_string(),
            git_hash: "deadbeef".to_string(),
            deploy_path: "/opt/pd".to_string(),
            start_timestamp: 123_456_789,
        })
        .unwrap();
        assert_eq!(
            String::from_utf8(encoded).unwrap(),
            r#"{"name":"tso-0","service-addr":"http://127.0.0.1:3379","version":"v8.0.0","git-hash":"deadbeef","deploy-path":"/opt/pd","start-timestamp":123456789}"#
        );
    }

    #[test]
    fn test_participant_bytes() {
        let encoded = encode_participant(&Participant {
            name: "http://127.0.0.1:3379-00042".to_string(),
            id: 4242,
            listen_urls: vec!["http://127.0.0.1:3379".to_string()],
        });
        assert_eq!(
            hex::encode(encoded),
            "0a1b687474703a2f2f3132372e302e302e313a333337392d30303034321092211a15687474703a2f2f3132372e302e302e313a33333739"
        );
    }

    #[test]
    fn test_trim_scheme() {
        assert!(equal_base_urls(
            "http://127.0.0.1:3379",
            "https://127.0.0.1:3379"
        ));
        assert!(equal_base_urls("127.0.0.1:3379", "http://127.0.0.1:3379"));
    }

    #[test]
    fn test_decode_keyspace_group_with_null_slices() {
        let group = decode_keyspace_group(
            br#"{"id":0,"user-kind":"basic","members":null,"keyspaces":[0],"merge-state":{"merge-list":null}}"#,
        )
        .unwrap();
        assert!(group.members.is_empty());
        assert_eq!(group.keyspaces, vec![0]);
        assert_eq!(group.merge_state.unwrap().merge_list, Vec::<u32>::new());
    }
}
