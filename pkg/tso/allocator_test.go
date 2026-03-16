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
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/pingcap/kvproto/pkg/tsopb"

	"github.com/tikv/pd/pkg/election"
	mcs "github.com/tikv/pd/pkg/mcs/utils/constant"
	"github.com/tikv/pd/pkg/member"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/tsoutil"
	"github.com/tikv/pd/pkg/utils/typeutil"
)

type stubTSOStorage struct {
	mu        sync.Mutex
	saveCalls int
	failCount int
	failLimit int
}

func (s *stubTSOStorage) LoadTimestamp(uint32) (time.Time, error) {
	return typeutil.ZeroTime, nil
}

func (s *stubTSOStorage) SaveTimestamp(_ context.Context, _ uint32, _ time.Time, _ *election.Leadership) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.saveCalls++
	if s.failLimit < 0 || s.failCount < s.failLimit {
		s.failCount++
		return errors.New("save failed")
	}
	return nil
}

func (s *stubTSOStorage) DeleteTimestamp(_ context.Context, _ uint32) error {
	return nil
}

func newTestAllocatorWithStorage(storage endpoint.TSOStorage, member member.Election) *Allocator {
	oracle := &timestampOracle{
		member:                 member,
		storage:                storage,
		saveInterval:           50 * time.Millisecond,
		updatePhysicalInterval: time.Millisecond,
		maxResetTSGap: func() time.Duration {
			return time.Hour
		},
		tsoMux:  &tsoObject{},
		metrics: newTSOMetrics("0"),
	}
	return &Allocator{
		ctx:             context.Background(),
		keyspaceGroupID: 0,
		member:          member,
		timestampOracle: oracle,
	}
}

func TestAllocatorSetTSO(t *testing.T) {
	re := require.New(t)
	member := newFakeElectionMember(true)
	storage := &fakeTSOStorage{}
	oracle := &timestampOracle{
		member:                 member,
		storage:                storage,
		saveInterval:           time.Second,
		updatePhysicalInterval: time.Millisecond,
		maxResetTSGap: func() time.Duration {
			return time.Hour
		},
		tsoMux:  &tsoObject{},
		metrics: newTSOMetrics("0"),
	}
	oracle.tsoMux.physical = time.Now().Add(-time.Second)
	oracle.tsoMux.logical = 1

	allocator := &Allocator{
		ctx:             context.Background(),
		keyspaceGroupID: 0,
		member:          member,
		timestampOracle: oracle,
	}

	ts := tsoutil.GenerateTS(tsoutil.GenerateTimestamp(time.Now(), 10))
	re.NoError(allocator.SetTSO(ts, true, true))
}

func TestAllocatorGetPrimaryAddr(t *testing.T) {
	re := require.New(t)
	member := newFakeElectionMember(true)
	member.servingUrls = []string{"http://primary"}
	allocator := &Allocator{member: member}
	re.Equal("http://primary", allocator.GetPrimaryAddr())

	member.servingUrls = nil
	re.Equal("", allocator.GetPrimaryAddr())
}

func TestAllocatorIsPrimaryElected(t *testing.T) {
	re := require.New(t)
	participant := member.NewParticipant(nil, keypath.MsParam{
		ServiceName: mcs.TSOServiceName,
		GroupID:     1,
	})
	participant.InitInfo(&tsopb.Participant{
		Name:       "p1",
		Id:         1,
		ListenUrls: []string{"http://p1"},
	}, "allocator primary check")
	participant.PromoteSelf()
	allocator := &Allocator{member: participant}
	re.True(allocator.isPrimaryElected())

	store := &s3RecordStore{
		store:  newFakeS3Store(),
		prefix: "test",
	}
	s3Participant := newTestS3Participant(store, 2, "p2", 2, time.Second)
	now := time.Now()
	record := newS3TSORecord(2)
	record.Primary = &s3PrimaryRecord{
		ID:                  s3Participant.ID(),
		Name:                s3Participant.Name(),
		ListenUrls:          s3Participant.selfParticipant().GetListenUrls(),
		LeaseExpireUnixNano: now.Add(time.Second).UnixNano(),
		UpdatedUnixNano:     now.UnixNano(),
	}
	_, err := store.save(context.Background(), 2, record, "", true)
	re.NoError(err)
	allocator = &Allocator{member: s3Participant}
	re.True(allocator.isPrimaryElected())
}

func TestAllocatorUpdateTSO(t *testing.T) {
	t.Run("retry-success", func(t *testing.T) {
		re := require.New(t)
		storage := &stubTSOStorage{failLimit: 1}
		member := newFakeElectionMember(true)
		allocator := newTestAllocatorWithStorage(storage, member)
		allocator.timestampOracle.tsoMux.physical = time.Now().Add(-time.Second)
		allocator.timestampOracle.tsoMux.logical = 1
		allocator.timestampOracle.lastSavedTime.Store(typeutil.ZeroTime)

		re.NoError(allocator.UpdateTSO())
		re.GreaterOrEqual(storage.saveCalls, 2)
	})

	t.Run("retry-exhausted", func(t *testing.T) {
		re := require.New(t)
		storage := &stubTSOStorage{failLimit: -1}
		member := newFakeElectionMember(true)
		allocator := newTestAllocatorWithStorage(storage, member)
		allocator.timestampOracle.tsoMux.physical = time.Now().Add(-time.Second)
		allocator.timestampOracle.tsoMux.logical = 1
		allocator.timestampOracle.lastSavedTime.Store(typeutil.ZeroTime)

		re.Error(allocator.UpdateTSO())
	})
}
