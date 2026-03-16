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
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	perrors "github.com/pingcap/errors"
	"github.com/pingcap/kvproto/pkg/tsopb"

	"github.com/tikv/pd/pkg/election"
	"github.com/tikv/pd/pkg/errs"
	mcs "github.com/tikv/pd/pkg/mcs/utils/constant"
	"github.com/tikv/pd/pkg/member"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/typeutil"
)

type fakeS3Store struct {
	mu      sync.Mutex
	seq     int64
	objects map[string]*fakeS3Object
}

type fakeS3Object struct {
	data []byte
	etag string
}

type errorS3Store struct {
	getErr error
}

func (s errorS3Store) Get(_ context.Context, _ string) ([]byte, string, error) {
	return nil, "", s.getErr
}

func (s errorS3Store) Put(_ context.Context, _ string, _ []byte, _ *string, _ bool) (string, error) {
	return "", s.getErr
}

func (s errorS3Store) Delete(_ context.Context, _ string) error {
	return s.getErr
}

func newFakeS3Store() *fakeS3Store {
	return &fakeS3Store{
		objects: make(map[string]*fakeS3Object),
	}
}

func (s *fakeS3Store) Get(_ context.Context, key string) ([]byte, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	obj, ok := s.objects[key]
	if !ok {
		return nil, "", errS3ObjectNotFound
	}
	data := make([]byte, len(obj.data))
	copy(data, obj.data)
	return data, obj.etag, nil
}

func (s *fakeS3Store) Put(_ context.Context, key string, data []byte, ifMatch *string, ifNoneMatch bool) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, exists := s.objects[key]
	if ifNoneMatch && exists {
		return "", errS3PreconditionFailed
	}
	if ifMatch != nil {
		if !exists || s.objects[key].etag != *ifMatch {
			return "", errS3PreconditionFailed
		}
	}
	s.seq++
	etag := fmt.Sprintf("v%d", s.seq)
	buf := make([]byte, len(data))
	copy(buf, data)
	s.objects[key] = &fakeS3Object{
		data: buf,
		etag: etag,
	}
	return etag, nil
}

func (s *fakeS3Store) Delete(_ context.Context, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.objects, key)
	return nil
}

func newTestS3Participant(store *s3RecordStore, groupID uint32, name string, id uint64, lease time.Duration) *s3Participant {
	base := member.NewParticipant(nil, keypath.MsParam{
		ServiceName: mcs.TSOServiceName,
		GroupID:     groupID,
	})
	base.InitInfo(&tsopb.Participant{
		Name:       name,
		Id:         id,
		ListenUrls: []string{"http://" + name},
	}, "test s3 election")
	return newS3Participant(base, store, groupID, int64(lease.Seconds()))
}

func TestS3ParticipantCampaignAndResign(t *testing.T) {
	re := require.New(t)
	store := &s3RecordStore{
		store:  newFakeS3Store(),
		prefix: "test",
	}
	p1 := newTestS3Participant(store, 1, "p1", 1, time.Second)
	p2 := newTestS3Participant(store, 1, "p2", 2, time.Second)

	re.NoError(p1.Campaign(context.Background(), 1))
	re.True(p1.IsServing())
	err := p2.Campaign(context.Background(), 1)
	re.True(perrors.ErrorEqual(err, errs.ErrEtcdTxnConflict))

	p1.Resign()
	re.NoError(p2.Campaign(context.Background(), 1))
	re.True(p2.IsServing())
}

func TestS3TSOStorageSaveAndLoad(t *testing.T) {
	re := require.New(t)
	store := &s3RecordStore{
		store:  newFakeS3Store(),
		prefix: "test",
	}
	p1 := newTestS3Participant(store, 2, "p1", 1, time.Second)
	re.NoError(p1.Campaign(context.Background(), 1))
	storage := newS3TSOStorage(store, p1)

	ts1 := time.Unix(100, 0)
	re.NoError(storage.SaveTimestamp(context.Background(), 2, ts1, nil))
	loaded, err := storage.LoadTimestamp(2)
	re.NoError(err)
	re.Equal(ts1, loaded)

	err = storage.SaveTimestamp(context.Background(), 2, time.Unix(50, 0), nil)
	re.Error(err)

	p1.Resign()
	err = storage.SaveTimestamp(context.Background(), 2, time.Unix(200, 0), nil)
	re.True(errs.IsLeaderChanged(err))
}

func TestS3ParticipantLeaseExpiry(t *testing.T) {
	re := require.New(t)
	store := &s3RecordStore{
		store:  newFakeS3Store(),
		prefix: "test",
	}
	p1 := newTestS3Participant(store, 3, "p1", 1, time.Second)
	p1.serving.Store(true)
	p1.leaseExpireNs.Store(time.Now().Add(-time.Second).UnixNano())
	re.False(p1.IsServing())
	re.False(p1.serving.Load())
}

func TestS3ParticipantCampaignCheckerAndPromoteSelf(t *testing.T) {
	re := require.New(t)
	store := &s3RecordStore{
		store:  newFakeS3Store(),
		prefix: "test",
	}
	p1 := newTestS3Participant(store, 7, "p1", 1, time.Second)
	re.Nil(p1.GetLeadership())
	p1.SetCampaignChecker(func(*election.Leadership) bool { return false })
	err := p1.Campaign(context.Background(), 1)
	re.Error(err)

	p1.SetCampaignChecker(nil)
	re.NoError(p1.Campaign(context.Background(), 1))
	p1.PromoteSelf()
	re.Equal(p1.ID(), p1.GetPrimaryID())
}

func TestS3ParticipantCheckPrimaryWatch(t *testing.T) {
	re := require.New(t)
	ctx := context.Background()
	store := &s3RecordStore{
		store:  newFakeS3Store(),
		prefix: "test",
	}

	record := newS3TSORecord(8)
	record.Primary = &s3PrimaryRecord{
		ID:                  9,
		Name:                "p9",
		ListenUrls:          []string{"http://p9"},
		LeaseExpireUnixNano: time.Now().Add(500 * time.Millisecond).UnixNano(),
		UpdatedUnixNano:     time.Now().UnixNano(),
	}
	_, err := store.save(ctx, 8, record, "", true)
	re.NoError(err)

	p1 := newTestS3Participant(store, 8, "p1", 1, time.Second)
	watcher, again := p1.CheckPrimary()
	re.False(again)
	re.NotNil(watcher)
	re.True(p1.IsPrimaryElected())
	re.Equal(uint64(9), p1.GetPrimaryID())

	primary, ok := watcher.(*s3Primary)
	re.True(ok)
	re.Contains(primary.String(), "s3-primary")

	re.NoError(store.delete(ctx, 8))
	done := make(chan struct{})
	go func() {
		primary.Watch(ctx)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("watch did not exit")
	}
}

func TestS3ParticipantCheckPrimaryErrors(t *testing.T) {
	re := require.New(t)
	ctx := context.Background()

	store := &s3RecordStore{
		store:  errorS3Store{getErr: errors.New("load failed")},
		prefix: "test",
	}
	p1 := newTestS3Participant(store, 11, "p1", 1, time.Second)
	watcher, again := p1.CheckPrimary()
	re.True(again)
	re.Nil(watcher)
	re.Equal(uint64(0), p1.GetPrimaryID())

	store = &s3RecordStore{
		store:  newFakeS3Store(),
		prefix: "test",
	}
	p2 := newTestS3Participant(store, 12, "p2", 2, time.Second)
	record := newS3TSORecord(12)
	record.Primary = &s3PrimaryRecord{
		ID:                  p2.ID(),
		Name:                p2.Name(),
		ListenUrls:          p2.selfParticipant().GetListenUrls(),
		LeaseExpireUnixNano: time.Now().Add(time.Second).UnixNano(),
		UpdatedUnixNano:     time.Now().UnixNano(),
	}
	_, err := store.save(ctx, 12, record, "", true)
	re.NoError(err)

	watcher, again = p2.CheckPrimary()
	re.False(again)
	re.Nil(watcher)
	re.Equal(uint64(0), p2.GetPrimaryID())

	loaded, etag, err := store.load(ctx, 12)
	re.NoError(err)
	loaded.Primary.LeaseExpireUnixNano = time.Now().Add(-time.Second).UnixNano()
	_, err = store.save(ctx, 12, loaded, etag, false)
	re.NoError(err)
	re.False(p2.IsPrimaryElected())
}

func TestS3ParticipantKeepAlive(t *testing.T) {
	re := require.New(t)
	store := &s3RecordStore{
		store:  newFakeS3Store(),
		prefix: "test",
	}
	p1 := newTestS3Participant(store, 9, "p1", 1, time.Second)
	re.NoError(p1.Campaign(context.Background(), 1))

	ctx, cancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
	defer cancel()
	done := make(chan struct{})
	go func() {
		p1.KeepAlive(ctx)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("keepalive did not exit")
	}
	re.True(p1.IsServing())
}

func TestS3TSOStorageDeleteTimestamp(t *testing.T) {
	re := require.New(t)
	store := &s3RecordStore{
		store:  newFakeS3Store(),
		prefix: "test",
	}
	p1 := newTestS3Participant(store, 10, "p1", 1, time.Second)
	re.NoError(p1.Campaign(context.Background(), 1))
	storage := newS3TSOStorage(store, p1)

	ts := time.Unix(100, 0)
	re.NoError(storage.SaveTimestamp(context.Background(), 10, ts, nil))
	re.NoError(storage.DeleteTimestamp(context.Background(), 10))
	loaded, err := storage.LoadTimestamp(10)
	re.NoError(err)
	re.Equal(typeutil.ZeroTime, loaded)
}

func TestS3ParticipantRefreshLeasePrecondition(t *testing.T) {
	re := require.New(t)
	store := &s3RecordStore{
		store:  newFakeS3Store(),
		prefix: "test",
	}
	p1 := newTestS3Participant(store, 4, "p1", 1, time.Second)
	re.NoError(p1.Campaign(context.Background(), 1))

	record, etag, err := store.load(context.Background(), 4)
	re.NoError(err)
	record.Timestamp = &s3TimestampRecord{SavedUnixNano: time.Now().UnixNano()}
	_, err = store.save(context.Background(), 4, record, etag, false)
	re.NoError(err)

	err = p1.refreshLease(context.Background())
	re.Error(err)
	re.True(errs.IsLeaderChanged(err))
	re.False(p1.IsServing())
}

func TestS3ParticipantSaveTimestampNotServing(t *testing.T) {
	re := require.New(t)
	store := &s3RecordStore{
		store:  newFakeS3Store(),
		prefix: "test",
	}
	p1 := newTestS3Participant(store, 5, "p1", 1, time.Second)

	err := p1.saveTimestamp(context.Background(), time.Unix(1, 0))
	re.Error(err)
	re.True(errs.IsLeaderChanged(err))

	p1.serving.Store(true)
	p1.leaseExpireNs.Store(time.Now().Add(time.Second).UnixNano())
	err = p1.saveTimestamp(context.Background(), time.Unix(2, 0))
	re.Error(err)
	re.True(errs.IsLeaderChanged(err))
}

func TestS3ParticipantServingUrls(t *testing.T) {
	re := require.New(t)
	store := &s3RecordStore{
		store:  newFakeS3Store(),
		prefix: "test",
	}
	p1 := newTestS3Participant(store, 6, "p1", 1, time.Second)
	p1.setPrimary(&tsopb.Participant{Name: "p2", Id: 2, ListenUrls: []string{"http://p2"}})
	re.Equal([]string{"http://p2"}, p1.GetServingUrls())
	p1.serving.Store(true)
	p1.leaseExpireNs.Store(time.Now().Add(time.Second).UnixNano())
	re.Equal([]string{"http://p1"}, p1.GetServingUrls())
}
