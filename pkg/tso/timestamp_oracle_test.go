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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/tikv/pd/pkg/election"
	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/utils/tsoutil"
	"github.com/tikv/pd/pkg/utils/typeutil"
)

type fakeElectionMember struct {
	id          uint64
	name        string
	memberValue string
	serving     atomic.Bool
	servingUrls []string
}

func newFakeElectionMember(serving bool) *fakeElectionMember {
	m := &fakeElectionMember{
		id:          1,
		name:        "fake",
		memberValue: "fake",
	}
	m.serving.Store(serving)
	return m
}

func (m *fakeElectionMember) ID() uint64 {
	return m.id
}

func (m *fakeElectionMember) Name() string {
	return m.name
}

func (m *fakeElectionMember) MemberValue() string {
	return m.memberValue
}

func (m *fakeElectionMember) Client() *clientv3.Client {
	return nil
}

func (m *fakeElectionMember) IsServing() bool {
	return m.serving.Load()
}

func (m *fakeElectionMember) PromoteSelf() {
	m.serving.Store(true)
}

func (m *fakeElectionMember) Campaign(context.Context, int64) error {
	m.serving.Store(true)
	return nil
}

func (m *fakeElectionMember) Resign() {
	m.serving.Store(false)
}

func (m *fakeElectionMember) GetServingUrls() []string {
	return m.servingUrls
}

func (m *fakeElectionMember) GetElectionPath() string {
	return ""
}

func (m *fakeElectionMember) GetLeadership() *election.Leadership {
	return nil
}

type fakeTSOStorage struct {
	mu        sync.Mutex
	ts        map[uint32]time.Time
	saveCalls int
	saveErr   error
}

func (s *fakeTSOStorage) LoadTimestamp(groupID uint32) (time.Time, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ts == nil {
		return typeutil.ZeroTime, nil
	}
	return s.ts[groupID], nil
}

func (s *fakeTSOStorage) SaveTimestamp(_ context.Context, groupID uint32, ts time.Time, _ *election.Leadership) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ts == nil {
		s.ts = make(map[uint32]time.Time)
	}
	s.saveCalls++
	s.ts[groupID] = ts
	return s.saveErr
}

func (s *fakeTSOStorage) DeleteTimestamp(_ context.Context, groupID uint32) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ts != nil {
		delete(s.ts, groupID)
	}
	return nil
}

func newTestOracle(storage *fakeTSOStorage, member *fakeElectionMember) *timestampOracle {
	return &timestampOracle{
		keyspaceGroupID:        0,
		member:                 member,
		storage:                storage,
		saveInterval:           50 * time.Millisecond,
		updatePhysicalInterval: time.Millisecond,
		maxResetTSGap: func() time.Duration {
			return time.Hour
		},
		tsoMux:        &tsoObject{},
		metrics:       newTSOMetrics("0"),
		lastSavedTime: atomic.Value{},
	}
}

func TestTimestampOracleSyncTimestampSkip(t *testing.T) {
	re := require.New(t)
	storage := &fakeTSOStorage{
		ts: map[uint32]time.Time{},
	}
	member := newFakeElectionMember(true)
	oracle := newTestOracle(storage, member)

	saved := time.Now().Add(time.Second).Truncate(time.Millisecond)
	storage.ts[0] = saved
	oracle.tsoMux.physical = saved
	oracle.lastSavedTime.Store(saved)

	re.NoError(oracle.syncTimestamp())
	re.Equal(0, storage.saveCalls)
}

func TestTimestampOracleResetUserTimestamp(t *testing.T) {
	re := require.New(t)
	storage := &fakeTSOStorage{}
	member := newFakeElectionMember(true)
	oracle := newTestOracle(storage, member)

	err := oracle.resetUserTimestamp(tsoutil.GenerateTS(tsoutil.GenerateTimestamp(time.Now(), 1)), false, false)
	re.Error(err)

	now := time.Now().Truncate(time.Millisecond)
	oracle.tsoMux.physical = now
	oracle.tsoMux.logical = 10

	smaller := tsoutil.GenerateTS(tsoutil.GenerateTimestamp(now.Add(-time.Second), 1))
	err = oracle.resetUserTimestamp(smaller, false, false)
	re.Error(err)

	err = oracle.resetUserTimestamp(smaller, true, false)
	re.NoError(err)

	smallerLogical := tsoutil.GenerateTS(tsoutil.GenerateTimestamp(now, 5))
	err = oracle.resetUserTimestamp(smallerLogical, false, false)
	re.Error(err)

	oracle.maxResetTSGap = func() time.Duration {
		return time.Second
	}
	tooLarge := tsoutil.GenerateTS(tsoutil.GenerateTimestamp(now.Add(2*time.Second), 1))
	err = oracle.resetUserTimestamp(tooLarge, false, false)
	re.Error(err)

	oracle.maxResetTSGap = func() time.Duration {
		return time.Hour
	}
	nextPhysical := now.Add(5 * time.Millisecond).Truncate(time.Millisecond)
	oracle.lastSavedTime.Store(nextPhysical)
	nextTS := tsoutil.GenerateTS(tsoutil.GenerateTimestamp(nextPhysical, 20))
	err = oracle.resetUserTimestamp(nextTS, false, false)
	re.NoError(err)
	re.Greater(storage.saveCalls, 0)
}

func TestTimestampOracleResetUserTimestampNotLeader(t *testing.T) {
	re := require.New(t)
	storage := &fakeTSOStorage{}
	member := newFakeElectionMember(false)
	oracle := newTestOracle(storage, member)
	oracle.tsoMux.physical = time.Now().Truncate(time.Millisecond)
	oracle.tsoMux.logical = 1

	err := oracle.resetUserTimestamp(tsoutil.GenerateTS(tsoutil.GenerateTimestamp(time.Now(), 2)), false, false)
	re.True(errs.IsLeaderChanged(err))
}

func TestTimestampOracleGetTS(t *testing.T) {
	re := require.New(t)
	storage := &fakeTSOStorage{}
	member := newFakeElectionMember(false)
	oracle := newTestOracle(storage, member)

	_, err := oracle.getTS(context.Background(), 0)
	re.Error(err)

	_, err = oracle.getTS(context.Background(), 1)
	re.Error(err)

	member.serving.Store(true)
	oracle.tsoMux.physical = time.Now().Truncate(time.Millisecond)
	oracle.tsoMux.logical = 0
	resp, err := oracle.getTS(context.Background(), 2)
	re.NoError(err)
	re.Equal(int64(2), resp.Logical)
}

func TestTimestampOracleUpdateTimestampPaths(t *testing.T) {
	re := require.New(t)
	storage := &fakeTSOStorage{}
	member := newFakeElectionMember(true)
	oracle := newTestOracle(storage, member)

	err := oracle.updateTimestamp()
	re.Error(err)

	oracle.tsoMux.physical = time.Now().Add(10 * time.Millisecond)
	oracle.tsoMux.logical = 1
	oracle.lastSavedTime.Store(time.Now().Add(time.Second))
	saveCalls := storage.saveCalls
	err = oracle.updateTimestamp()
	re.NoError(err)
	re.Equal(saveCalls, storage.saveCalls)

	oracle.tsoMux.physical = time.Now().Add(-time.Second)
	oracle.tsoMux.logical = 1
	oracle.lastSavedTime.Store(typeutil.ZeroTime)
	err = oracle.updateTimestamp()
	re.NoError(err)
	re.Greater(storage.saveCalls, saveCalls)
}

func TestTimestampOracleGetTSLogicalOverflow(t *testing.T) {
	re := require.New(t)
	storage := &fakeTSOStorage{}
	member := newFakeElectionMember(true)
	oracle := newTestOracle(storage, member)
	oracle.updatePhysicalInterval = time.Millisecond
	oracle.tsoMux.physical = time.Now().Truncate(time.Millisecond)
	oracle.tsoMux.logical = maxLogical - 1

	_, err := oracle.getTS(context.Background(), 1)
	re.Error(err)
	re.True(strings.Contains(err.Error(), "maximum number of retries"))
}
