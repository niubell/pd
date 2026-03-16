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
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/tikv/pd/pkg/storage/kv"
	s3storage "github.com/tikv/pd/pkg/storage/s3"
	"github.com/tikv/pd/pkg/utils/keypath"
)

type fakeKeyspaceS3Store struct {
	mu      sync.Mutex
	seq     int64
	objects map[string]*fakeKeyspaceS3Object
}

type fakeKeyspaceS3Object struct {
	data []byte
	etag string
}

func newFakeKeyspaceS3Store() *fakeKeyspaceS3Store {
	return &fakeKeyspaceS3Store{
		objects: make(map[string]*fakeKeyspaceS3Object),
	}
}

func (s *fakeKeyspaceS3Store) Get(_ context.Context, key string) ([]byte, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	obj, ok := s.objects[key]
	if !ok {
		return nil, "", s3storage.ErrObjectNotFound
	}
	data := make([]byte, len(obj.data))
	copy(data, obj.data)
	return data, obj.etag, nil
}

func (s *fakeKeyspaceS3Store) Put(_ context.Context, key string, data []byte, ifMatch *string, ifNoneMatch bool) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, exists := s.objects[key]
	if ifNoneMatch && exists {
		return "", s3storage.ErrPreconditionFailed
	}
	if ifMatch != nil {
		if !exists || s.objects[key].etag != *ifMatch {
			return "", s3storage.ErrPreconditionFailed
		}
	}
	s.seq++
	etag := fmt.Sprintf("v%d", s.seq)
	buf := make([]byte, len(data))
	copy(buf, data)
	s.objects[key] = &fakeKeyspaceS3Object{
		data: buf,
		etag: etag,
	}
	return etag, nil
}

func (s *fakeKeyspaceS3Store) Delete(_ context.Context, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.objects, key)
	return nil
}

func (s *fakeKeyspaceS3Store) List(_ context.Context, prefix string) ([]string, error) {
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

func TestKeyspaceS3SaveLoad(t *testing.T) {
	re := require.New(t)
	store := newFakeKeyspaceS3Store()
	keyspaceStorage := &s3KeyspaceStorage{store: store, key: "test"}
	keyspaces := makeTestKeyspaces()
	err := keyspaceStorage.RunInTxn(context.TODO(), func(txn kv.Txn) error {
		for _, keyspace := range keyspaces {
			re.NoError(keyspaceStorage.SaveKeyspaceID(txn, keyspace.Id, keyspace.Name))
			re.NoError(keyspaceStorage.SaveKeyspaceMeta(txn, keyspace))
		}
		return nil
	})
	re.NoError(err)

	err = keyspaceStorage.RunInTxn(context.TODO(), func(txn kv.Txn) error {
		for _, expectedMeta := range keyspaces {
			loadSuccess, id, err := keyspaceStorage.LoadKeyspaceID(txn, expectedMeta.Name)
			re.NoError(err)
			re.True(loadSuccess)
			re.Equal(expectedMeta.Id, id)
			loadedMeta, err := keyspaceStorage.LoadKeyspaceMeta(txn, expectedMeta.Id)
			re.NoError(err)
			re.Equal(expectedMeta, loadedMeta)
		}
		return nil
	})
	re.NoError(err)

	err = keyspaceStorage.RunInTxn(context.TODO(), func(txn kv.Txn) error {
		loadSuccess, id, err := keyspaceStorage.LoadKeyspaceID(txn, "non-existing keyspace")
		re.NoError(err)
		re.False(loadSuccess)
		re.Zero(id)
		meta, err := keyspaceStorage.LoadKeyspaceMeta(txn, 999)
		re.NoError(err)
		re.Nil(meta)
		return nil
	})
	re.NoError(err)

	store.mu.Lock()
	raw := store.objects["test"].data
	store.mu.Unlock()
	re.True(json.Valid(raw))
}

func TestKeyspaceS3LoadRange(t *testing.T) {
	re := require.New(t)
	store := newFakeKeyspaceS3Store()
	keyspaceStorage := &s3KeyspaceStorage{store: store, key: "test"}
	keyspaces := makeTestKeyspaces()
	err := keyspaceStorage.RunInTxn(context.TODO(), func(txn kv.Txn) error {
		for _, keyspace := range keyspaces {
			re.NoError(keyspaceStorage.SaveKeyspaceMeta(txn, keyspace))
		}
		return nil
	})
	re.NoError(err)

	err = keyspaceStorage.RunInTxn(context.TODO(), func(txn kv.Txn) error {
		loadedKeyspaces, err := keyspaceStorage.LoadRangeKeyspace(txn, keyspaces[0].GetId(), 0)
		re.NoError(err)
		re.ElementsMatch(keyspaces, loadedKeyspaces)

		loadedKeyspaces2, err := keyspaceStorage.LoadRangeKeyspace(txn, keyspaces[1].GetId(), 0)
		re.NoError(err)
		re.ElementsMatch(keyspaces[1:], loadedKeyspaces2)

		loadedKeyspace3, err := keyspaceStorage.LoadRangeKeyspace(txn, 1, 1)
		re.NoError(err)
		re.ElementsMatch(keyspaces[:1], loadedKeyspace3)
		return nil
	})
	re.NoError(err)
}

func TestKeyspaceS3TxnRemove(t *testing.T) {
	re := require.New(t)
	store := newFakeKeyspaceS3Store()
	keyspaceStorage := &s3KeyspaceStorage{store: store, key: "test"}
	keyspaces := makeTestKeyspaces()
	err := keyspaceStorage.RunInTxn(context.TODO(), func(txn kv.Txn) error {
		re.NoError(keyspaceStorage.SaveKeyspaceID(txn, keyspaces[0].Id, keyspaces[0].Name))
		re.NoError(keyspaceStorage.SaveKeyspaceMeta(txn, keyspaces[0]))
		re.NoError(txn.Remove(keypath.KeyspaceMetaPath(keyspaces[0].Id)))
		re.NoError(txn.Remove(keypath.KeyspaceIDPath(keyspaces[0].Name)))
		return nil
	})
	re.NoError(err)

	err = keyspaceStorage.RunInTxn(context.TODO(), func(txn kv.Txn) error {
		meta, err := keyspaceStorage.LoadKeyspaceMeta(txn, keyspaces[0].Id)
		re.NoError(err)
		re.Nil(meta)
		loadSuccess, _, err := keyspaceStorage.LoadKeyspaceID(txn, keyspaces[0].Name)
		re.NoError(err)
		re.False(loadSuccess)
		return nil
	})
	re.NoError(err)
}
