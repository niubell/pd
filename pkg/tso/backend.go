// Copyright 2026 TiKV Project Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package tso

import s3storage "github.com/tikv/pd/pkg/storage/s3"

// StorageBackend defines the backend used by the TSO service for primary election and
// timestamp window persistence.
type StorageBackend string

const (
	// StorageBackendEtcd uses etcd for primary election and timestamp persistence.
	StorageBackendEtcd StorageBackend = "etcd"
	// StorageBackendS3 uses S3-compatible object storage for primary election and timestamp persistence.
	StorageBackendS3 StorageBackend = "s3"
)

// StorageConfig configures the backend for TSO primary election and timestamp persistence.
type StorageConfig struct {
	Backend StorageBackend `toml:"backend" json:"backend"`
	S3      S3Config       `toml:"s3" json:"s3"`
}

// S3Config defines the configuration for the S3 backend.
// Credentials are resolved via the standard AWS SDK default chain unless overridden.
type S3Config = s3storage.Config
