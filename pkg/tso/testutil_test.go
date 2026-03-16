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

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/tikv/pd/pkg/utils/grpcutil"
)

func TestTestServiceConfigGetters(t *testing.T) {
	re := require.New(t)
	tlsCfg := &grpcutil.TLSConfig{CertPath: "cert"}
	cfg := &TestServiceConfig{
		Name:                      "test",
		BackendEndpoints:          "http://127.0.0.1:2379",
		ListenAddr:                "http://127.0.0.1:3379",
		AdvertiseListenAddr:       "http://127.0.0.1:3379",
		TSOStorageBackend:         StorageBackendS3,
		TSOS3Config:               S3Config{Region: "r", Bucket: "b"},
		LeaderLease:               5,
		TSOUpdatePhysicalInterval: time.Millisecond,
		TSOSaveInterval:           time.Second,
		MaxResetTSGap:             time.Hour,
		TLSConfig:                 tlsCfg,
	}

	re.Equal("test", cfg.GetName())
	re.Equal("http://127.0.0.1:2379", cfg.GetBackendEndpoints())
	re.Equal("http://127.0.0.1:3379", cfg.GetListenAddr())
	re.Equal(StorageBackendS3, cfg.GetTSOStorageBackend())
	re.Equal(cfg.TSOS3Config, cfg.GetTSOS3Config())
	re.Equal(tlsCfg, cfg.GetTLSConfig())
}
