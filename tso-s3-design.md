# Design: TSO S3 Backend

Status: Draft

## Background
The TSO service currently relies on etcd for primary election and persisting the last saved timestamp window. For some deployments, an object store is preferred for durability and operational simplicity. This document describes the S3 backend that replaces **only** the TSO election and timestamp persistence paths with S3-compatible object storage, while keeping the rest of the system unchanged.

## Goals
- Provide a pluggable S3 backend for TSO primary election and timestamp persistence.
- Preserve safety properties: single-primary, monotonic timestamps, and bounded clock rollback.
- Work with AWS S3 and S3-compatible object stores that support conditional writes.
- Keep the existing TSO allocator logic and keyspace group behavior unchanged.

## Non-Goals
- Replacing etcd for keyspace group metadata, service registry, or other PD metadata.
- Changing the TSO API, client behavior, or timestamp format.
- Providing a multi-object transactional model beyond S3 conditional writes.

## Scope of Change
Only the following responsibilities move to S3:
- Primary election state (who is primary for each keyspace group).
- Persisted timestamp window (last saved physical time for each keyspace group).

Etcd remains in use for:
- TSO service registry and watch loops.
- Keyspace group membership/distribution metadata and watches.

## Architecture Overview

### Components
- **S3 record store** (`pkg/tso/s3_store.go`)
  - Wraps AWS SDK v2 S3 client.
  - Provides `Get`, `Put`, `Delete` with ETag-based conditional writes.
- **S3 election participant** (`pkg/tso/s3_election.go`)
  - Implements the `member.Election` interface without etcd leadership.
  - Uses a single S3 record per keyspace group to coordinate primary election.
- **S3 timestamp storage** (`pkg/tso/s3_storage.go`)
  - Loads/saves the last saved timestamp via the same S3 record.
- **Keyspace group manager integration** (`pkg/tso/keyspace_group_manager.go`)
  - Initializes the S3 store and injects S3-based election/storage when configured.

### Data Model
One JSON object per keyspace group is stored in S3:

```
<Prefix>/group-00001.json
<Prefix>/group-00002.json
...
```

Record format (versioned):

```
{
  "version": 1,
  "group_id": 1,
  "primary": {
    "id": 123,
    "name": "tso-<addr>-00001",
    "listen_urls": ["http://<addr>"],
    "lease_expire_unix_nano": 1234567890,
    "updated_unix_nano": 1234567000
  },
  "timestamp": {
    "saved_unix_nano": 1234560000,
    "updated_unix_nano": 1234567000
  }
}
```

### Object Key Prefix
- If `tso-storage.s3.prefix` is set, it is used directly (trimmed of leading/trailing `/`).
- Otherwise, the default prefix is `pd/tso/cluster-<cluster_id>`.
- If `cluster_id` is not initialized and prefix is empty, startup fails (explicit prefix required).

## Sequence Diagrams

### Campaign Primary (S3)

```
Participant        S3 Store
     |                |
     |  GetObject     |
     |--------------->|
     |  record/etag   |
     |<---------------|
     |                |
     |  PutObject     |
     |  (If-None-Match: *  or  If-Match: etag)
     |--------------->|
     |  new etag      |
     |<---------------|
     |                |
     |  Serve as primary
```

### KeepAlive Lease Refresh

```
Primary            S3 Store
   |                  |
   |  PutObject       |
   |  (If-Match: etag, update lease_expire_unix_nano)
   |----------------->|
   |  new etag        |
   |<-----------------|
   |                  |
   |  continue serving
```

### Save Timestamp (monotonic)

```
Primary            S3 Store
   |                  |
   |  GetObject       |
   |----------------->|
   |  record/etag     |
   |<-----------------|
   |                  |
   |  Validate ts > saved_unix_nano
   |                  |
   |  PutObject       |
   |  (If-Match: etag, update saved_unix_nano + lease)
   |----------------->|
   |  new etag        |
   |<-----------------|
```

## Primary Election Flow (S3)
1. **Campaign**
   - Read the record from S3.
   - If an unexpired primary exists, return conflict (no campaign success).
   - Write a new primary record using `If-None-Match: *` for first write or `If-Match: <etag>` for update.
2. **KeepAlive**
   - Primary periodically refreshes `lease_expire_unix_nano` and `updated_unix_nano`.
   - The refresh uses `If-Match` to ensure only the current primary can update.
3. **CheckPrimary**
   - Other participants poll S3.
   - If a valid primary exists, they watch by polling until the primary changes or expires.
   - If the record shows the current participant as primary but the process does not hold state, it re-campaigns.
4. **Resign**
   - Primary clears `primary` in the record and saves with `If-Match`.

### Lease Semantics
- Lease duration is configured by `tso.lease` (seconds).
- KeepAlive interval is `lease/3`, clamped to a minimum of 200ms.
- Primary validity is defined strictly by `lease_expire_unix_nano` stored in S3.

## Timestamp Persistence Flow
- **SaveTimestamp**: primary writes a new `saved_unix_nano` if and only if it is strictly greater than the previous value, and refreshes the lease in the same conditional write.
- **LoadTimestamp**: allocator loads the last saved timestamp at startup; missing records yield zero time.
- **DeleteTimestamp**: removal is supported via object delete (used for cleanup paths).

## Consistency and Safety
- **Single-primary**: enforced by S3 conditional writes (`If-Match`, `If-None-Match`) and lease expiration.
- **Monotonic timestamps**: `saveTimestamp` rejects any write that is not strictly increasing.
- **Split-brain avoidance**: a leader that loses its conditional write (ETag mismatch) stops serving and resigns.
- **Polling-based watch**: S3 does not provide watch streams; polling uses a conservative interval based on the lease.

## Requirements on S3-Compatible Storage
- Support conditional `PutObject` with `If-Match` and `If-None-Match`.
- Return stable ETag values for the object content so conditional updates work.
- Provide read-after-write consistency for `GetObject` on the same key.

## Configuration
Configuration is defined under `tso-storage` in the TSO server config.

Example (TOML):

```toml
[tso-storage]
backend = "s3"

[tso-storage.s3]
region = "us-east-1"
bucket = "pd-tso"
prefix = "pd/tso/cluster-1"
endpoint = ""                 # Optional, for S3-compatible services
force-path-style = false       # Optional, useful for MinIO
role-arn = ""                  # Optional, assume role
access-key = ""                # Optional, if using static credentials
secret-access-key = ""         # Optional, if using static credentials
session-token = ""             # Optional, for temporary credentials
```

Credential resolution:
- If `access-key` and `secret-access-key` are set, static credentials are used (both must be set).
- Otherwise the standard AWS SDK default credential chain is used.

## Operational Considerations
- **Bucket lifecycle**: objects are small JSON records; versioning is optional but can help auditing.
- **Latency**: election and keepalive involve S3 RTT; choose a lease that tolerates expected latency.
- **Failure mode**: if S3 is unavailable, primary election and timestamp persistence will fail, and TSO service will be unavailable.
- **Backwards compatibility**: etcd remains the default backend; switching back is supported by config change.

## Testing
- Unit tests use a fake in-memory S3 store (`pkg/tso/s3_backend_test.go`, `pkg/tso/s3_store_test.go`).
- Integration tests should validate behavior against a real S3-compatible endpoint (e.g., MinIO) with conditional write support.

## Open Questions / Future Work
- Clarify documented S3 consistency requirements for all supported S3-compatible providers.
- Add explicit metrics for S3 election/persistence latency and error rates.
- Consider optional object version retention policy or garbage collection for deleted groups.
