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

package compatibility_test

import (
	"encoding/hex"
	"encoding/json"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/tsopb"
	"github.com/stretchr/testify/require"

	"github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/pkg/mcs/discovery"
	mcs "github.com/tikv/pd/pkg/mcs/utils/constant"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/tso"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/tsoutil"
	"github.com/tikv/pd/pkg/utils/typeutil"
)

func TestTSOMicroserviceEtcdPathContract(t *testing.T) {
	re := require.New(t)

	oldClusterID := keypath.ClusterID()
	keypath.SetClusterID(9527)
	defer keypath.SetClusterID(oldClusterID)

	re.Equal("/ms/9527/tso/registry/", keypath.ServicePath(mcs.TSOServiceName))
	re.Equal(
		"/ms/9527/tso/registry/http://127.0.0.1:3379",
		keypath.RegistryPath(mcs.TSOServiceName, "http://127.0.0.1:3379"),
	)
	re.Equal(
		"/ms/9527/tso/00000/primary",
		keypath.ElectionPath(&keypath.MsParam{ServiceName: mcs.TSOServiceName, GroupID: 0}),
	)
	re.Equal(
		"/ms/9527/tso/keyspace_groups/election/00042/primary",
		keypath.ElectionPath(&keypath.MsParam{ServiceName: mcs.TSOServiceName, GroupID: 42}),
	)
	re.Equal(
		"/ms/9527/tso/00000/primary/expected_primary",
		keypath.ExpectedPrimaryPath(&keypath.MsParam{ServiceName: mcs.TSOServiceName, GroupID: 0}),
	)
	re.Equal(
		"/ms/9527/tso/keyspace_groups/election/00042/primary/expected_primary",
		keypath.ExpectedPrimaryPath(&keypath.MsParam{ServiceName: mcs.TSOServiceName, GroupID: 42}),
	)
	re.Equal("/pd/9527/timestamp", keypath.TimestampPath(constant.DefaultKeyspaceGroupID))
	re.Equal("/ms/9527/tso/00042/gta/timestamp", keypath.TimestampPath(42))
	re.Equal("/pd/9527/tso/keyspace_groups/membership/", keypath.KeyspaceGroupIDPrefix())
	re.Equal("/pd/9527/tso/keyspace_groups/membership/00042", keypath.KeyspaceGroupIDPath(42))

	groupID, err := tso.ExtractKeyspaceGroupIDFromPath(
		keypath.GetCompiledKeyspaceGroupIDRegexp(),
		"/pd/9527/tso/keyspace_groups/membership/00042",
	)
	re.NoError(err)
	re.Equal(uint32(42), groupID)
}

func TestTSOMicroserviceEncodingContract(t *testing.T) {
	t.Run("tso-layout", func(t *testing.T) {
		re := require.New(t)

		composed := tsoutil.ComposeTS(1704164645678, 42)
		re.Equal(uint64(446736536876613674), composed)

		physical, logical := tsoutil.ParseTSUint64(composed)
		re.Equal(uint64(1704164645678), physical)
		re.Equal(uint64(42), logical)
	})

	t.Run("timestamp-bytes", func(t *testing.T) {
		re := require.New(t)

		ts := time.Date(2024, time.January, 2, 3, 4, 5, 678900000, time.UTC)
		data := typeutil.Uint64ToBytes(uint64(ts.UnixNano()))
		re.Equal("17a668b758786320", hex.EncodeToString(data))

		decoded, err := typeutil.ParseTimestamp(data)
		re.NoError(err)
		re.True(decoded.Equal(ts))
	})

	t.Run("service-registry-json", func(t *testing.T) {
		re := require.New(t)

		entry := &discovery.ServiceRegistryEntry{
			Name:           "tso-0",
			ServiceAddr:    "http://127.0.0.1:3379",
			Version:        "v8.0.0",
			GitHash:        "deadbeef",
			DeployPath:     "/opt/pd",
			StartTimestamp: 123456789,
		}
		data, err := json.Marshal(entry)
		re.NoError(err)
		re.Equal(
			`{"name":"tso-0","service-addr":"http://127.0.0.1:3379","version":"v8.0.0","git-hash":"deadbeef","deploy-path":"/opt/pd","start-timestamp":123456789}`,
			string(data),
		)
	})

	t.Run("keyspace-group-json", func(t *testing.T) {
		re := require.New(t)

		normal := &endpoint.KeyspaceGroup{
			ID:       42,
			UserKind: endpoint.Standard.String(),
			Members: []endpoint.KeyspaceGroupMember{
				{Address: "http://127.0.0.1:3379", Priority: 0},
				{Address: "http://127.0.0.1:3380", Priority: 100},
			},
			Keyspaces: []uint32{100, 101},
		}
		data, err := json.Marshal(normal)
		re.NoError(err)
		re.Equal(
			`{"id":42,"user-kind":"standard","members":[{"address":"http://127.0.0.1:3379","priority":0},{"address":"http://127.0.0.1:3380","priority":100}],"keyspaces":[100,101]}`,
			string(data),
		)

		split := &endpoint.KeyspaceGroup{
			ID:         43,
			UserKind:   endpoint.Standard.String(),
			SplitState: &endpoint.SplitState{SplitSource: 42},
			Members: []endpoint.KeyspaceGroupMember{
				{Address: "http://127.0.0.1:3379", Priority: 0},
			},
			Keyspaces: []uint32{101},
		}
		data, err = json.Marshal(split)
		re.NoError(err)
		re.Equal(
			`{"id":43,"user-kind":"standard","split-state":{"split-source":42},"members":[{"address":"http://127.0.0.1:3379","priority":0}],"keyspaces":[101]}`,
			string(data),
		)

		merge := &endpoint.KeyspaceGroup{
			ID:         0,
			UserKind:   endpoint.Basic.String(),
			MergeState: &endpoint.MergeState{MergeList: []uint32{42, 43}},
			Members: []endpoint.KeyspaceGroupMember{
				{Address: "http://127.0.0.1:3379", Priority: 0},
			},
			Keyspaces: []uint32{0, 100, 101},
		}
		data, err = json.Marshal(merge)
		re.NoError(err)
		re.Equal(
			`{"id":0,"user-kind":"basic","merge-state":{"merge-list":[42,43]},"members":[{"address":"http://127.0.0.1:3379","priority":0}],"keyspaces":[0,100,101]}`,
			string(data),
		)
	})

	t.Run("participant-proto", func(t *testing.T) {
		re := require.New(t)

		participant := &tsopb.Participant{
			Name:       "http://127.0.0.1:3379-00042",
			Id:         4242,
			ListenUrls: []string{"http://127.0.0.1:3379"},
		}
		data, err := participant.Marshal()
		re.NoError(err)
		re.Equal(
			"0a1b687474703a2f2f3132372e302e302e313a333337392d30303034321092211a15687474703a2f2f3132372e302e302e313a33333739",
			hex.EncodeToString(data),
		)

		var decoded tsopb.Participant
		re.NoError(decoded.Unmarshal(data))
		re.Equal(participant.GetName(), decoded.GetName())
		re.Equal(participant.GetId(), decoded.GetId())
		re.Equal(participant.GetListenUrls(), decoded.GetListenUrls())
	})
}
