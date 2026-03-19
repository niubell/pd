//! etcd path helpers that must stay wire-compatible with the Go TSO service.

use anyhow::{bail, Result};

pub const DEFAULT_KEYSPACE_GROUP_ID: u32 = 0;
pub const DEFAULT_KEYSPACE_ID: u32 = 0;
pub const MAX_KEYSPACE_GROUP_COUNT_IN_USE: u32 = 4096;

/// Returns the microservice registry prefix.
pub fn service_registry_prefix(cluster_id: u64) -> String {
    format!("/ms/{cluster_id}/tso/registry/")
}

/// Returns the registry key for one TSO service address.
pub fn service_registry_path(cluster_id: u64, service_addr: &str) -> String {
    format!("/ms/{cluster_id}/tso/registry/{service_addr}")
}

/// Returns the primary election key for a keyspace group.
pub fn primary_path(cluster_id: u64, group_id: u32) -> String {
    if group_id == DEFAULT_KEYSPACE_GROUP_ID {
        format!("/ms/{cluster_id}/tso/00000/primary")
    } else {
        format!("/ms/{cluster_id}/tso/keyspace_groups/election/{group_id:05}/primary")
    }
}

/// Returns the expected-primary election key for a keyspace group.
pub fn expected_primary_path(cluster_id: u64, group_id: u32) -> String {
    if group_id == DEFAULT_KEYSPACE_GROUP_ID {
        format!("/ms/{cluster_id}/tso/00000/primary/expected_primary")
    } else {
        format!(
            "/ms/{cluster_id}/tso/keyspace_groups/election/{group_id:05}/primary/expected_primary"
        )
    }
}

/// Returns the timestamp key for a keyspace group.
pub fn timestamp_path(cluster_id: u64, group_id: u32) -> String {
    if group_id == DEFAULT_KEYSPACE_GROUP_ID {
        format!("/pd/{cluster_id}/timestamp")
    } else {
        format!("/ms/{cluster_id}/tso/{group_id:05}/gta/timestamp")
    }
}

/// Returns the keyspace-group membership prefix.
pub fn keyspace_group_membership_prefix(cluster_id: u64) -> String {
    format!("/pd/{cluster_id}/tso/keyspace_groups/membership/")
}

/// Returns the keyspace-group membership key.
pub fn keyspace_group_membership_path(cluster_id: u64, group_id: u32) -> String {
    format!("/pd/{cluster_id}/tso/keyspace_groups/membership/{group_id:05}")
}

/// Returns the cluster ID path.
pub fn cluster_id_path() -> &'static str {
    "/pd/cluster_id"
}

/// Extracts the group ID from a membership path.
pub fn extract_group_id(path: &str) -> Result<u32> {
    let group_id = path
        .rsplit('/')
        .next()
        .ok_or_else(|| anyhow::anyhow!("invalid keyspace group membership path: {path}"))?;
    let value: u32 = group_id.parse()?;
    if value >= MAX_KEYSPACE_GROUP_COUNT_IN_USE {
        bail!("invalid keyspace group id {value}");
    }
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_group_paths() {
        assert_eq!(service_registry_prefix(9527), "/ms/9527/tso/registry/");
        assert_eq!(
            service_registry_path(9527, "http://127.0.0.1:3379"),
            "/ms/9527/tso/registry/http://127.0.0.1:3379"
        );
        assert_eq!(primary_path(9527, 0), "/ms/9527/tso/00000/primary");
        assert_eq!(
            expected_primary_path(9527, 0),
            "/ms/9527/tso/00000/primary/expected_primary"
        );
        assert_eq!(timestamp_path(9527, 0), "/pd/9527/timestamp");
        assert_eq!(
            keyspace_group_membership_path(9527, 42),
            "/pd/9527/tso/keyspace_groups/membership/00042"
        );
        assert_eq!(
            extract_group_id("/pd/9527/tso/keyspace_groups/membership/00042").unwrap(),
            42
        );
    }

    #[test]
    fn test_non_default_group_paths() {
        assert_eq!(
            primary_path(9527, 42),
            "/ms/9527/tso/keyspace_groups/election/00042/primary"
        );
        assert_eq!(
            expected_primary_path(9527, 42),
            "/ms/9527/tso/keyspace_groups/election/00042/primary/expected_primary"
        );
        assert_eq!(timestamp_path(9527, 42), "/ms/9527/tso/00042/gta/timestamp");
        assert_eq!(
            keyspace_group_membership_prefix(9527),
            "/pd/9527/tso/keyspace_groups/membership/"
        );
        assert_eq!(cluster_id_path(), "/pd/cluster_id");
    }

    #[test]
    fn test_extract_group_id_rejects_invalid_paths() {
        assert!(
            extract_group_id("/pd/9527/tso/keyspace_groups/membership/not-a-number")
                .unwrap_err()
                .to_string()
                .contains("invalid digit")
        );
        assert_eq!(
            extract_group_id("/pd/9527/tso/keyspace_groups/membership/04096")
                .unwrap_err()
                .to_string(),
            "invalid keyspace group id 4096"
        );
    }
}
