# Design: Keyspace S3 Backend

Status: Draft

## Background
Keyspace metadata (create/update/query) is currently stored in etcd. In high-throughput deployments, etcd can become a bottleneck. We introduce an optional S3 backend to store keyspace metadata, selectable via configuration, while keeping etcd as the default.

The S3 backend stores keyspace data in JSON and reuses the existing S3 integration patterns already present in the repository.

## Goals
- Provide an **optional** S3 backend for keyspace metadata storage.
- Keep the design **simple** and **minimal**; reuse existing S3 code.
- Maintain **API and behavior compatibility** with the current keyspace manager.
- Ensure production readiness with **ETag-based concurrency control**.
- Keep the **default** backend as etcd.

## Non-Goals
- Replacing etcd for other PD metadata (e.g. keyspace groups, leader election, cluster metadata).
- Introducing a generic multi-object transactional layer on top of S3.
- Changing keyspace protobuf definitions or external APIs.

## Architecture Overview

### Components
- **S3 helper package**: `pkg/storage/s3/s3.go`
  - Shared S3 config and object store wrapper.
  - ETag-based conditional writes and error mapping.
- **Keyspace S3 storage**: `pkg/storage/keyspace_s3.go`
  - Implements `endpoint.KeyspaceStorage` using a single S3 JSON object.
  - Uses conditional writes to simulate transaction conflicts.
- **Server wiring**: `server/server.go`
  - Chooses keyspace storage backend based on `keyspace.storage.backend`.
- **Config**: `server/config/config.go`, `conf/config.toml`
  - Adds `keyspace.storage` config with backend and S3 settings.

### Data Model
All keyspace metadata is stored in a single JSON object in S3:

```
<prefix>/keyspaces.json
```

Record format (versioned):

```
{
  "version": 1,
  "keyspaces": {
    "10": { ... KeyspaceMeta json ... },
    "11": { ... KeyspaceMeta json ... }
  },
  "name_index": {
    "keyspace1": 10,
    "keyspace2": 11
  },
  "ids": [10, 11]
}
```

Notes:
- `keyspaces` is keyed by decimal string ID.
- `name_index` maps keyspace name to ID.
- `ids` is a sorted list of keyspace IDs for efficient range scans.
- `version` allows forward compatibility.

### Object Key Prefix
If `keyspace.storage.s3.prefix` is set, it is used directly (trimmed of leading/trailing `/`).
Otherwise the default prefix is:

```
pd/keyspace/cluster-<cluster_id>
```

If `cluster_id` is not initialized and prefix is empty, initialization fails to avoid ambiguity.

## Concurrency and Consistency
- The keyspace S3 backend implements a **single-object** transactional model.
- Each `RunInTxn` loads the full JSON object and re-saves it with `If-Match` (ETag).
- If the ETag has changed, the write fails and is mapped to `ErrEtcdTxnConflict`, preserving existing semantics.
- This preserves **conflict detection** and prevents lost updates, matching the existing transaction usage pattern for keyspace metadata.

## Backward Compatibility
- The default backend remains **etcd**, so existing deployments are unaffected.
- The JSON record is versioned (`version: 1`) to allow safe evolution.
- No change to keyspace protobuf structures or external APIs.

## Performance Considerations
- Reads/writes are a **single S3 object** per transaction. This avoids multiple object round-trips.
- Range scans are served from the in-memory `ids` list to reduce allocations and sorting.
- The JSON record size scales with total keyspaces; this is acceptable for the current expected keyspace counts. If growth becomes significant, sharding may be considered in the future.

## Failure Handling
- S3 `PreconditionFailed` is mapped to `ErrEtcdTxnConflict` to preserve caller retry logic.
- Missing object is treated as empty record.
- JSON marshal/unmarshal errors are wrapped in `ErrJSONMarshal/ErrJSONUnmarshal`.

## Configuration
Example (TOML):

```toml
[keyspace]
# pre-alloc = []

[keyspace.storage]
backend = "s3"

[keyspace.storage.s3]
region = "us-east-1"
bucket = "pd-keyspace"
prefix = "pd/keyspace/cluster-1"
endpoint = ""          # Optional, for S3-compatible services
force-path-style = false
role-arn = ""
access-key = ""        # Optional, for static credentials
secret-access-key = ""
session-token = ""
```

Defaults:
- `backend = "etcd"`
- `bucket = "pd-keyspace"`

## Testing
- Unit tests added for S3 keyspace storage:
  - Save/Load keyspace meta and name mapping.
  - Range scanning.
  - Transactional removal behavior.
- Tests use a fake in-memory S3 store with ETag semantics.

## Security Considerations
- Credential resolution uses the AWS SDK default chain unless static credentials are provided.
- No secrets are logged.

## Open Questions / Future Work
- If keyspace count grows significantly, consider sharding the JSON record.
- Add metrics for S3 latency and conflict rates.
- Consider optional compression for large records.
