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
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/keyspace/constant"
	"github.com/tikv/pd/pkg/mcs/discovery"
	mcs "github.com/tikv/pd/pkg/mcs/utils/constant"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/storage/kv"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/tsoutil"
)

func newTestKeyspaceGroupManager(cfg *TestServiceConfig, httpClient *http.Client) *KeyspaceGroupManager {
	serviceID := &discovery.ServiceRegistryEntry{ServiceAddr: cfg.GetAdvertiseListenAddr()}
	return NewKeyspaceGroupManager(context.Background(), serviceID, nil, httpClient, "unit-test", cfg)
}

func newTestAllocatorWithMember(groupID uint32, member *s3Participant) *Allocator {
	oracle := &timestampOracle{
		keyspaceGroupID:        groupID,
		member:                 member,
		storage:                &fakeTSOStorage{},
		saveInterval:           time.Second,
		updatePhysicalInterval: time.Millisecond,
		maxResetTSGap: func() time.Duration {
			return time.Hour
		},
		tsoMux:  &tsoObject{},
		metrics: newTSOMetrics(strconv.FormatUint(uint64(groupID), 10)),
	}
	return &Allocator{
		keyspaceGroupID: groupID,
		member:          member,
		timestampOracle: oracle,
	}
}

func seedS3Primary(store *s3RecordStore, participant *s3Participant, groupID uint32, expire time.Time) error {
	record := newS3TSORecord(groupID)
	record.Primary = &s3PrimaryRecord{
		ID:                  participant.ID(),
		Name:                participant.Name(),
		ListenUrls:          participant.selfParticipant().GetListenUrls(),
		LeaseExpireUnixNano: expire.UnixNano(),
		UpdatedUnixNano:     time.Now().UnixNano(),
	}
	_, err := store.save(context.Background(), groupID, record, "", true)
	if err != nil {
		return err
	}
	participant.serving.Store(true)
	participant.leaseExpireNs.Store(expire.UnixNano())
	return nil
}

func TestKeyspaceGroupManagerFindGroupAndAllocator(t *testing.T) {
	re := require.New(t)
	cfg := &TestServiceConfig{
		BackendEndpoints:          "http://127.0.0.1:0",
		AdvertiseListenAddr:       "http://127.0.0.1:0",
		TSOUpdatePhysicalInterval: time.Millisecond,
		TSOSaveInterval:           time.Second,
		MaxResetTSGap:             time.Hour,
	}
	kgm := newTestKeyspaceGroupManager(cfg, nil)
	group := &endpoint.KeyspaceGroup{
		ID:                  constant.DefaultKeyspaceGroupID,
		Keyspaces:           []uint32{10},
		KeyspaceLookupTable: map[uint32]struct{}{10: {}},
	}
	kgm.kgs[constant.DefaultKeyspaceGroupID] = group
	kgm.keyspaceLookupTable[10] = constant.DefaultKeyspaceGroupID
	allocator := &Allocator{}
	kgm.allocators[constant.DefaultKeyspaceGroupID] = allocator

	gotAllocator, gotGroup, groupID, _, err := kgm.FindGroupByKeyspaceID(10)
	re.NoError(err)
	re.Equal(uint32(constant.DefaultKeyspaceGroupID), groupID)
	re.Equal(group, gotGroup)
	re.Equal(allocator, gotAllocator)

	_, err = kgm.GetAllocator(1)
	re.Error(err)
	re.True(strings.Contains(err.Error(), errs.NotServedErr))
}

func TestKeyspaceGroupManagerGetMinTS(t *testing.T) {
	re := require.New(t)
	cfg := &TestServiceConfig{
		BackendEndpoints:          "http://127.0.0.1:0",
		AdvertiseListenAddr:       "http://127.0.0.1:0",
		TSOUpdatePhysicalInterval: time.Millisecond,
		TSOSaveInterval:           time.Second,
		MaxResetTSGap:             time.Hour,
	}
	kgm := newTestKeyspaceGroupManager(cfg, nil)

	store := &s3RecordStore{
		store:  newFakeS3Store(),
		prefix: "test",
	}
	p1 := newTestS3Participant(store, 1, "p1", 1, time.Second)
	p2 := newTestS3Participant(store, 2, "p2", 2, time.Second)
	re.NoError(seedS3Primary(store, p1, 1, time.Now().Add(time.Second)))
	re.NoError(seedS3Primary(store, p2, 2, time.Now().Add(time.Second)))

	allocator1 := newTestAllocatorWithMember(1, p1)
	allocator1.timestampOracle.tsoMux.physical = time.Unix(100, 0)
	allocator2 := newTestAllocatorWithMember(2, p2)
	allocator2.timestampOracle.tsoMux.physical = time.Unix(200, 0)

	kgm.allocators[1] = allocator1
	kgm.allocators[2] = allocator2
	kgm.kgs[1] = &endpoint.KeyspaceGroup{ID: 1}
	kgm.kgs[2] = &endpoint.KeyspaceGroup{
		ID:         2,
		SplitState: &endpoint.SplitState{SplitSource: 1},
	}
	kgm.kgs[3] = &endpoint.KeyspaceGroup{ID: 3}

	ts, asked, total, err := kgm.GetMinTS()
	re.NoError(err)
	re.Equal(uint32(2), asked)
	re.Equal(uint32(3), total)
	expected := tsoutil.GenerateTimestamp(time.Unix(100, 0), 1)
	re.Equal(0, tsoutil.CompareTimestamp(&ts, expected))

	kgm2 := newTestKeyspaceGroupManager(cfg, nil)
	kgm2.kgs[1] = &endpoint.KeyspaceGroup{ID: 1}
	kgm2.allocators[1] = &Allocator{member: newFakeElectionMember(true)}
	_, _, _, err = kgm2.GetMinTS()
	re.Error(err)
}

func TestKeyspaceGroupManagerFinishSplitAndMerge(t *testing.T) {
	re := require.New(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	cfg := &TestServiceConfig{
		BackendEndpoints:          server.URL,
		AdvertiseListenAddr:       "http://127.0.0.1:0",
		TSOUpdatePhysicalInterval: time.Millisecond,
		TSOSaveInterval:           time.Second,
		MaxResetTSGap:             time.Hour,
	}
	kgm := newTestKeyspaceGroupManager(cfg, server.Client())
	kgm.kgs[1] = &endpoint.KeyspaceGroup{
		ID:         1,
		SplitState: &endpoint.SplitState{SplitSource: 0},
	}
	re.NoError(kgm.finishSplitKeyspaceGroup(1))
	re.Nil(kgm.kgs[1].SplitState)

	kgm.kgs[2] = &endpoint.KeyspaceGroup{
		ID:         2,
		MergeState: &endpoint.MergeState{MergeList: []uint32{1}},
	}
	re.NoError(kgm.finishMergeKeyspaceGroup(2))
	re.Nil(kgm.kgs[2].MergeState)
}

func TestKeyspaceGroupManagerIsPrimaryGone(t *testing.T) {
	re := require.New(t)
	oldClusterID := keypath.ClusterID()
	keypath.SetClusterID(1)
	defer keypath.SetClusterID(oldClusterID)

	cfg := &TestServiceConfig{
		BackendEndpoints:          "http://127.0.0.1:0",
		AdvertiseListenAddr:       "http://127.0.0.1:0",
		TSOUpdatePhysicalInterval: time.Millisecond,
		TSOSaveInterval:           time.Second,
		MaxResetTSGap:             time.Hour,
	}

	kgm := newTestKeyspaceGroupManager(cfg, nil)
	kgm.backend = StorageBackendEtcd
	kgm.etcdStorage = endpoint.NewStorageEndpoint(kv.NewMemoryKV(), nil)
	kgm.storage = kgm.etcdStorage

	electionPath := keypath.ElectionPath(&keypath.MsParam{ServiceName: mcs.TSOServiceName, GroupID: 1})
	re.NoError(kgm.etcdStorage.Save(electionPath, "primary"))
	gone, err := kgm.isPrimaryGone(1)
	re.NoError(err)
	re.False(gone)
	re.NoError(kgm.etcdStorage.Remove(electionPath))
	gone, err = kgm.isPrimaryGone(1)
	re.NoError(err)
	re.True(gone)

	store := &s3RecordStore{store: newFakeS3Store(), prefix: "test"}
	kgm.backend = StorageBackendS3
	kgm.s3Store = store
	record := newS3TSORecord(2)
	record.Primary = &s3PrimaryRecord{
		ID:                  10,
		Name:                "p",
		ListenUrls:          []string{"http://p"},
		LeaseExpireUnixNano: time.Now().Add(time.Second).UnixNano(),
		UpdatedUnixNano:     time.Now().UnixNano(),
	}
	_, err = store.save(context.Background(), 2, record, "", true)
	re.NoError(err)
	gone, err = kgm.isPrimaryGone(2)
	re.NoError(err)
	re.False(gone)
	record.Primary.LeaseExpireUnixNano = time.Now().Add(-time.Second).UnixNano()
	_, err = store.save(context.Background(), 2, record, "", false)
	re.NoError(err)
	gone, err = kgm.isPrimaryGone(2)
	re.NoError(err)
	re.True(gone)
}

func TestKeyspaceGroupManagerMiscHelpers(t *testing.T) {
	re := require.New(t)
	cfg := &TestServiceConfig{
		BackendEndpoints:          "http://127.0.0.1:0",
		AdvertiseListenAddr:       "http://127.0.0.1:0",
		TSOUpdatePhysicalInterval: time.Millisecond,
		TSOSaveInterval:           time.Second,
		MaxResetTSGap:             time.Hour,
		TSOStorageBackend:         StorageBackendS3,
	}
	kgm := newTestKeyspaceGroupManager(cfg, nil)
	re.Error(kgm.initStorageBackend())

	kgm.splittingGroups[1] = time.Now()
	kgm.splittingGroups[2] = time.Now()
	groups := kgm.getSplittingGroups()
	re.Len(groups, 2)
}

func TestKeyspaceGroupManagerCheckTSOSplit(t *testing.T) {
	re := require.New(t)
	cfg := &TestServiceConfig{
		BackendEndpoints:          "http://127.0.0.1:0",
		AdvertiseListenAddr:       "http://127.0.0.1:0",
		TSOUpdatePhysicalInterval: time.Millisecond,
		TSOSaveInterval:           time.Second,
		MaxResetTSGap:             time.Hour,
	}
	kgm := newTestKeyspaceGroupManager(cfg, nil)

	store := &s3RecordStore{
		store:  newFakeS3Store(),
		prefix: "test",
	}
	source := newTestS3Participant(store, 1, "source", 1, time.Second)
	target := newTestS3Participant(store, 2, "target", 2, time.Second)
	re.NoError(seedS3Primary(store, source, 1, time.Now().Add(time.Second)))
	re.NoError(seedS3Primary(store, target, 2, time.Now().Add(time.Second)))

	sourceAllocator := newTestAllocatorWithMember(1, source)
	sourceAllocator.timestampOracle.tsoMux.physical = time.Unix(200, 0)
	targetAllocator := newTestAllocatorWithMember(2, target)
	targetAllocator.timestampOracle.tsoMux.physical = time.Unix(100, 0)
	kgm.allocators[1] = sourceAllocator
	kgm.allocators[2] = targetAllocator
	kgm.kgs[1] = &endpoint.KeyspaceGroup{ID: 1, SplitState: &endpoint.SplitState{SplitSource: 1}}
	kgm.kgs[2] = &endpoint.KeyspaceGroup{ID: 2, SplitState: &endpoint.SplitState{SplitSource: 1}}

	re.NoError(kgm.checkTSOSplit(2))

	targetAllocator.timestampOracle.tsoMux.physical = time.Unix(300, 0)
	sourceAllocator.timestampOracle.tsoMux.physical = time.Unix(100, 0)
	re.NoError(kgm.checkTSOSplit(2))
}

func TestKeyspaceGroupManagerMergingChecker(t *testing.T) {
	re := require.New(t)
	cfg := &TestServiceConfig{
		BackendEndpoints:          "http://127.0.0.1:0",
		AdvertiseListenAddr:       "http://127.0.0.1:0",
		TSOUpdatePhysicalInterval: time.Millisecond,
		TSOSaveInterval:           time.Second,
		MaxResetTSGap:             time.Hour,
	}
	kgm := newTestKeyspaceGroupManager(cfg, nil)
	kgm.backend = StorageBackendS3
	kgm.storage = &fakeTSOStorage{
		ts: map[uint32]time.Time{
			4: time.Unix(100, 0),
		},
	}
	kgm.s3Store = &s3RecordStore{store: newFakeS3Store(), prefix: "test"}

	participant := newTestS3Participant(kgm.s3Store, 3, "merge-target", 3, time.Second)
	re.NoError(seedS3Primary(kgm.s3Store, participant, 3, time.Now().Add(time.Second)))
	allocator := newTestAllocatorWithMember(3, participant)
	allocator.timestampOracle.tsoMux.physical = time.Unix(50, 0)
	kgm.allocators[3] = allocator
	kgm.kgs[3] = &endpoint.KeyspaceGroup{ID: 3, MergeState: &endpoint.MergeState{MergeList: []uint32{4}}}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	kgm.wg.Add(1)
	go kgm.mergingChecker(ctx, 3, []uint32{4})
	done := make(chan struct{})
	go func() {
		kgm.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(12 * time.Second):
		t.Fatal("merging checker did not exit")
	}
}
