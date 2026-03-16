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

package storage

import (
	"context"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/pingcap/kvproto/pkg/metapb"

	"github.com/tikv/pd/pkg/core"
	s3storage "github.com/tikv/pd/pkg/storage/s3"
)

type memObject struct {
	data []byte
	etag string
}

type memObjectStore struct {
	mu       sync.Mutex
	objects  map[string]memObject
	nextETag uint64
}

func newMemObjectStore() *memObjectStore {
	return &memObjectStore{
		objects: make(map[string]memObject),
	}
}

func (s *memObjectStore) Get(ctx context.Context, key string) ([]byte, string, error) {
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	obj, ok := s.objects[key]
	if !ok {
		return nil, "", s3storage.ErrObjectNotFound
	}
	data := append([]byte(nil), obj.data...)
	return data, obj.etag, nil
}

func (s *memObjectStore) Put(ctx context.Context, key string, data []byte, ifMatch *string, ifNoneMatch bool) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	obj, ok := s.objects[key]
	if ifNoneMatch && ok {
		return "", s3storage.ErrPreconditionFailed
	}
	if ifMatch != nil {
		if !ok || obj.etag != *ifMatch {
			return "", s3storage.ErrPreconditionFailed
		}
	}
	s.nextETag++
	etag := strconv.FormatUint(s.nextETag, 10)
	s.objects[key] = memObject{
		data: append([]byte(nil), data...),
		etag: etag,
	}
	return etag, nil
}

func (s *memObjectStore) Delete(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.objects[key]; !ok {
		return s3storage.ErrObjectNotFound
	}
	delete(s.objects, key)
	return nil
}

func (s *memObjectStore) List(ctx context.Context, prefix string) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	keys := make([]string, 0)
	for key := range s.objects {
		if strings.HasPrefix(key, prefix) {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	return keys, nil
}

func TestS3RegionStorage(t *testing.T) {
	re := require.New(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	store := newMemObjectStore()
	storage := newS3RegionStorage(ctx, store, "test-prefix", nil)

	regions := make([]*core.RegionInfo, 0)
	appendRegionFunc := func(region *core.RegionInfo) []*core.RegionInfo {
		regions = append(regions, region)
		return nil
	}

	region1 := newTestRegionMeta(1)
	region2 := newTestRegionMeta(2)
	re.NoError(storage.SaveRegion(region1))
	re.NoError(storage.SaveRegion(region2))

	err := storage.LoadRegions(ctx, appendRegionFunc)
	re.NoError(err)
	re.Empty(regions)

	re.NoError(storage.Flush())

	regions = regions[:0]
	err = storage.LoadRegions(ctx, appendRegionFunc)
	re.NoError(err)
	re.Len(regions, 2)
	re.Equal(region1, regions[0].GetMeta())
	re.Equal(region2, regions[1].GetMeta())

	var loaded metapb.Region
	ok, err := storage.LoadRegion(1, &loaded)
	re.NoError(err)
	re.True(ok)
	re.Equal(region1, &loaded)

	re.NoError(storage.DeleteRegion(region1))
	re.NoError(storage.Flush())
	ok, err = storage.LoadRegion(1, &loaded)
	re.NoError(err)
	re.False(ok)

	re.NoError(storage.Close())
}
